#!/usr/bin/env python3
"""
Celery-Enhanced Web Crawler - Production Scale
Built for Specular Cybersecurity Take-Home Challenge

This builds on simple_crawler.py by adding Celery for distributed processing.
It maintains the same clean BFS algorithm but scales horizontally.

Key Enhancement:
- Same BFS algorithm as simple_crawler.py
- Celery task queue for distributed crawling
- Redis for task coordination and result storage
- Maintains all the clarity and documentation of the simple version
"""

import argparse
import json
import logging
import sys
import time
import uuid
from typing import Dict, List, Set, Optional
from urllib.parse import urlparse

from celery import Celery
import redis

# Import our proven crawler logic
from simple_crawler import SimpleCrawler, CrawlResult, CrawlStatistics

# Configure logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

# Celery configuration
celery_app = Celery(
    'crawler',
    broker='redis://localhost:6379/0',
    backend='redis://localhost:6379/0'
)

celery_app.conf.update(
    task_serializer='json',
    result_serializer='json',
    accept_content=['json'],
    result_expires=3600,  # Results expire after 1 hour
    task_routes={
        'celery_crawler.crawl_url_task': {'queue': 'crawl_queue'},
        'celery_crawler.aggregate_results': {'queue': 'aggregate_queue'}
    }
)

# Redis client for coordination
redis_client = redis.Redis(host='localhost', port=6379, db=0, decode_responses=True)


@celery_app.task(bind=True)
def crawl_url_task(self, url: str, depth: int, max_depth: int, allowed_domains: List[str], 
                  blacklisted_extensions: List[str], timeout: int = 10):
    """
    Celery task to crawl a single URL
    
    This task:
    1. Crawls the given URL using our proven SimpleCrawler logic
    2. Returns the crawl result and any new URLs found
    3. Stores intermediate results in Redis for progress tracking
    """
    logger.info(f"[Worker {self.request.id[:8]}] Crawling: {url} (depth {depth})")
    
    try:
        # Create a single-URL crawler (reuse our proven logic)
        crawler = SimpleCrawler(
            max_depth=max_depth,
            allowed_domains=allowed_domains,
            blacklisted_extensions=blacklisted_extensions,
            timeout=timeout
        )
        
        # Crawl just this URL
        result = crawler.crawl_url(url, depth)
        
        # Extract any new links if we're under max depth
        new_links = []
        if depth < max_depth and result.status_code == 200:
            try:
                # Get the response again to extract links (in production, we'd cache this)
                import requests
                response = requests.get(url, timeout=timeout, allow_redirects=True)
                if 'text/html' in response.headers.get('content-type', '').lower():
                    new_links = crawler.extract_links(response.text, url)
                    # Filter the links
                    new_links = [link for link in new_links if crawler.should_crawl_url(link)]
            except Exception as e:
                logger.warning(f"Failed to extract links from {url}: {str(e)}")
        
        logger.info(f"[Worker {self.request.id[:8]}] ✓ Crawled: {url} ({result.status_code}) - Found {len(new_links)} new links")
        
        return {
            'result': {
                'url': result.url,
                'status_code': result.status_code,
                'content_size': result.content_size,
                'title': result.title,
                'depth': result.depth,
                'domain': result.domain,
                'timestamp': result.timestamp.isoformat(),
                'error': result.error
            },
            'new_links': new_links
        }
        
    except Exception as e:
        logger.error(f"[Worker {self.request.id[:8]}] Error crawling {url}: {str(e)}")
        return {
            'result': {
                'url': url,
                'status_code': 999,
                'content_size': 0,
                'title': None,
                'depth': depth,
                'domain': urlparse(url).netloc,
                'timestamp': time.time(),
                'error': str(e)
            },
            'new_links': []
        }


class DistributedCrawler:
    """
    Distributed BFS Crawler using Celery
    
    This maintains the same BFS algorithm as SimpleCrawler but distributes
    the work across multiple Celery workers for horizontal scaling.
    """
    
    def __init__(self, max_depth: int = 2, allowed_domains: List[str] = None,
                 blacklisted_extensions: List[str] = None, timeout: int = 10):
        self.max_depth = max_depth
        self.allowed_domains = allowed_domains or []
        self.blacklisted_extensions = blacklisted_extensions or []
        self.timeout = timeout
        
    def crawl(self, start_url: str, job_id: str = None) -> str:
        """
        Start distributed crawl and return job ID for tracking
        
        Algorithm (Distributed BFS):
        1. Submit start_url as first Celery task
        2. Each task returns its result + new URLs found
        3. Submit new URLs as additional tasks
        4. Continue until all tasks complete
        5. Aggregate results from Redis
        """
        if not job_id:
            job_id = str(uuid.uuid4())
            
        logger.info(f"Starting distributed crawl {job_id} from {start_url}")
        
        # Initialize tracking data in Redis
        redis_client.hset(f"crawl:{job_id}", mapping={
            'status': 'running',
            'start_url': start_url,
            'start_time': time.time(),
            'total_submitted': 0,
            'total_completed': 0,
            'visited_urls': json.dumps(set())
        })
        
        # Submit initial task
        self._submit_url_task(start_url, 0, job_id)
        
        return job_id
    
    def _submit_url_task(self, url: str, depth: int, job_id: str):
        """Submit a single URL crawling task"""
        task = crawl_url_task.delay(
            url, depth, self.max_depth, 
            self.allowed_domains, self.blacklisted_extensions, self.timeout
        )
        
        # Track the task
        redis_client.hset(f"crawl:{job_id}:tasks", task.id, json.dumps({
            'url': url,
            'depth': depth,
            'status': 'pending',
            'submitted_at': time.time()
        }))
        
        # Increment counter
        redis_client.hincrby(f"crawl:{job_id}", 'total_submitted', 1)
        
        # Set up callback to process results
        task.get(callback=lambda result: self._process_task_result(result, task.id, job_id), propagate=False)
    
    def _process_task_result(self, result: dict, task_id: str, job_id: str):
        """Process completed task result and submit new tasks if needed"""
        
        # Store the result
        redis_client.hset(f"crawl:{job_id}:results", task_id, json.dumps(result))
        
        # Update task status
        redis_client.hset(f"crawl:{job_id}:tasks", task_id, json.dumps({
            **json.loads(redis_client.hget(f"crawl:{job_id}:tasks", task_id)),
            'status': 'completed',
            'completed_at': time.time()
        }))
        
        # Increment completed counter
        redis_client.hincrby(f"crawl:{job_id}", 'total_completed', 1)
        
        # Submit new URL tasks
        current_depth = result['result']['depth']
        if current_depth < self.max_depth:
            visited_urls = set(json.loads(redis_client.hget(f"crawl:{job_id}", 'visited_urls') or '[]'))
            
            for new_url in result['new_links']:
                if new_url not in visited_urls:
                    visited_urls.add(new_url)
                    self._submit_url_task(new_url, current_depth + 1, job_id)
            
            # Update visited set
            redis_client.hset(f"crawl:{job_id}", 'visited_urls', json.dumps(list(visited_urls)))
        
        # Check if crawl is complete
        total_submitted = int(redis_client.hget(f"crawl:{job_id}", 'total_submitted') or 0)
        total_completed = int(redis_client.hget(f"crawl:{job_id}", 'total_completed') or 0)
        
        if total_submitted == total_completed:
            self._finalize_crawl(job_id)
    
    def _finalize_crawl(self, job_id: str):
        """Finalize crawl and calculate statistics"""
        logger.info(f"Finalizing crawl {job_id}")
        
        # Collect all results
        results = []
        result_keys = redis_client.hkeys(f"crawl:{job_id}:results")
        
        for task_id in result_keys:
            result_data = json.loads(redis_client.hget(f"crawl:{job_id}:results", task_id))
            results.append(result_data['result'])
        
        # Calculate statistics (reuse our proven logic)
        stats = self._calculate_statistics(results)
        
        # Store final results
        redis_client.hset(f"crawl:{job_id}", mapping={
            'status': 'completed',
            'end_time': time.time(),
            'final_stats': json.dumps(stats.__dict__),
            'final_results': json.dumps(results)
        })
        
        logger.info(f"Crawl {job_id} completed: {stats.total_urls_crawled} URLs")
    
    def _calculate_statistics(self, results: List[dict]) -> CrawlStatistics:
        """Calculate statistics from results (reuse SimpleCrawler logic)"""
        stats = CrawlStatistics()
        
        for result in results:
            stats.total_urls_crawled += 1
            
            if result['status_code'] >= 400:
                stats.total_errors += 1
            
            stats.status_code_distribution[result['status_code']] = (
                stats.status_code_distribution.get(result['status_code'], 0) + 1
            )
            
            stats.domain_distribution[result['domain']] = (
                stats.domain_distribution.get(result['domain'], 0) + 1
            )
        
        return stats
    
    def get_status(self, job_id: str) -> dict:
        """Get crawl job status"""
        job_data = redis_client.hgetall(f"crawl:{job_id}")
        
        if not job_data:
            return {'error': 'Job not found'}
        
        return {
            'job_id': job_id,
            'status': job_data.get('status', 'unknown'),
            'start_url': job_data.get('start_url'),
            'progress': {
                'submitted': int(job_data.get('total_submitted', 0)),
                'completed': int(job_data.get('total_completed', 0))
            },
            'duration': time.time() - float(job_data.get('start_time', time.time()))
        }
    
    def get_results(self, job_id: str) -> dict:
        """Get final crawl results"""
        job_data = redis_client.hgetall(f"crawl:{job_id}")
        
        if not job_data:
            return {'error': 'Job not found'}
        
        if job_data.get('status') != 'completed':
            return {'error': 'Job not completed yet', 'status': job_data.get('status')}
        
        return {
            'job_id': job_id,
            'statistics': json.loads(job_data.get('final_stats', '{}')),
            'results': json.loads(job_data.get('final_results', '[]')),
            'duration': float(job_data.get('end_time', 0)) - float(job_data.get('start_time', 0))
        }


def main():
    """Command-line interface for distributed crawler"""
    parser = argparse.ArgumentParser(
        description="Distributed Web Crawler with Celery",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  # Start a distributed crawl
  python celery_crawler.py crawl https://example.com --max-depth 2
  
  # Check crawl status
  python celery_crawler.py status <job_id>
  
  # Get crawl results
  python celery_crawler.py results <job_id>
  
  # Start Celery worker (run in separate terminal)
  celery -A celery_crawler worker --loglevel=info
        """
    )
    
    subparsers = parser.add_subparsers(dest='command', help='Available commands')
    
    # Crawl command
    crawl_parser = subparsers.add_parser('crawl', help='Start a distributed crawl')
    crawl_parser.add_argument('start_url', help='Starting URL to crawl')
    crawl_parser.add_argument('--max-depth', '-d', type=int, default=2, help='Maximum crawl depth')
    crawl_parser.add_argument('--domains', '-D', nargs='*', default=[], help='Allowed domains')
    crawl_parser.add_argument('--blacklist', '-b', nargs='*',
                             default=['.jpg', '.jpeg', '.png', '.gif', '.css', '.js', '.ico'],
                             help='Blacklisted file extensions')
    crawl_parser.add_argument('--timeout', '-t', type=int, default=10, help='HTTP timeout')
    crawl_parser.add_argument('--wait', '-w', action='store_true', help='Wait for completion')
    
    # Status command
    status_parser = subparsers.add_parser('status', help='Check crawl status')
    status_parser.add_argument('job_id', help='Job ID to check')
    
    # Results command
    results_parser = subparsers.add_parser('results', help='Get crawl results')
    results_parser.add_argument('job_id', help='Job ID to get results for')
    results_parser.add_argument('--verbose', '-v', action='store_true', help='Show detailed results')
    
    args = parser.parse_args()
    
    if not args.command:
        parser.print_help()
        sys.exit(1)
    
    crawler = DistributedCrawler(
        max_depth=args.max_depth if hasattr(args, 'max_depth') else 2,
        allowed_domains=args.domains if hasattr(args, 'domains') else [],
        blacklisted_extensions=args.blacklist if hasattr(args, 'blacklist') else [],
        timeout=args.timeout if hasattr(args, 'timeout') else 10
    )
    
    if args.command == 'crawl':
        job_id = crawler.crawl(args.start_url)
        print(f"✓ Crawl started with job ID: {job_id}")
        
        if args.wait:
            print("⏳ Waiting for completion...")
            while True:
                status = crawler.get_status(job_id)
                if status.get('status') == 'completed':
                    results = crawler.get_results(job_id)
                    print(f"✅ Crawl completed in {results['duration']:.2f}s")
                    print(f"📊 Total URLs: {results['statistics']['total_urls_crawled']}")
                    break
                elif status.get('status') == 'failed':
                    print("❌ Crawl failed")
                    break
                else:
                    progress = status.get('progress', {})
                    print(f"⏳ Progress: {progress.get('completed', 0)}/{progress.get('submitted', 0)} tasks")
                    time.sleep(2)
    
    elif args.command == 'status':
        status = crawler.get_status(args.job_id)
        print(json.dumps(status, indent=2))
    
    elif args.command == 'results':
        results = crawler.get_results(args.job_id)
        if args.verbose:
            print(json.dumps(results, indent=2))
        else:
            if 'statistics' in results:
                stats = results['statistics']
                print(f"📊 Crawl Results:")
                print(f"  • Total URLs: {stats.get('total_urls_crawled', 0)}")
                print(f"  • Errors: {stats.get('total_errors', 0)}")
                print(f"  • Duration: {results.get('duration', 0):.2f}s")


if __name__ == "__main__":
    main()