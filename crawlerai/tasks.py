import logging
import asyncio
import os
import hashlib
import json
import time
from typing import Dict, Any, List, Optional
from urllib.parse import urljoin, urlparse
from datetime import datetime

import redis
import requests
from bs4 import BeautifulSoup
from celery import Celery
from celery.result import AsyncResult

from .models import CrawlRequest
from .crawler import WebCrawler

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

import os

# Get Redis connection from environment
REDIS_URL = os.getenv('REDIS_URL', 'redis://localhost:6379/0')
CELERY_BROKER_URL = os.getenv('CELERY_BROKER_URL', REDIS_URL)
CELERY_RESULT_BACKEND = os.getenv('CELERY_RESULT_BACKEND', REDIS_URL)

# Initialize Celery app
celery_app = Celery(
    'crawlerai',
    broker=CELERY_BROKER_URL,
    backend=CELERY_RESULT_BACKEND,
    include=['crawlerai.tasks']
)

# Celery configuration
celery_app.conf.update(
    task_serializer='json',
    accept_content=['json'],
    result_serializer='json',
    timezone='UTC',
    enable_utc=True,
    task_track_started=True,
    task_time_limit=30 * 60,  # 30 minutes
    task_soft_time_limit=25 * 60,  # 25 minutes
    worker_prefetch_multiplier=1,
    worker_max_tasks_per_child=1000,
)

# Initialize Redis client for distributed coordination
redis_client = redis.Redis.from_url(REDIS_URL, decode_responses=True)


def extract_links_from_html(html_content: str, base_url: str) -> List[str]:
    """Extract all links from HTML content"""
    try:
        soup = BeautifulSoup(html_content, 'html.parser')
        links = []
        
        for anchor in soup.find_all('a', href=True):
            href = anchor['href'].strip()
            if href and not href.startswith('#'):  # Skip empty and fragment-only links
                absolute_url = urljoin(base_url, href)
                links.append(absolute_url)
        
        return list(set(links))  # Remove duplicates
        
    except Exception as e:
        logger.error(f"Failed to parse HTML from {base_url}: {str(e)}")
        return []


def extract_title_from_html(html_content: str) -> Optional[str]:
    """Extract page title from HTML content"""
    try:
        soup = BeautifulSoup(html_content, 'html.parser')
        title_tag = soup.find('title')
        return title_tag.get_text().strip() if title_tag else None
    except Exception:
        return None


def should_crawl_url(url: str, allowed_domains: List[str], blacklisted_extensions: List[str]) -> bool:
    """Check if URL should be crawled based on filters"""
    parsed = urlparse(url)
    
    # Domain filtering
    if allowed_domains and parsed.netloc not in allowed_domains:
        return False
    
    # Extension blacklist
    path = parsed.path.lower()
    if any(path.endswith(ext.lower()) for ext in blacklisted_extensions):
        return False
    
    return True


@celery_app.task(bind=True, name='crawl_distributed_url')
def crawl_distributed_url(self, url: str, depth: int, crawl_job_id: str, 
                         max_depth: int = 2, allowed_domains: List[str] = None,
                         blacklisted_extensions: List[str] = None, timeout: int = 10):
    """
    Distributed URL crawling with Redis-based deduplication
    
    This task crawls a single URL and submits new tasks for any links found.
    Uses Redis atomic operations to ensure no URL is crawled twice.
    
    Args:
        url: URL to crawl
        depth: Current crawl depth  
        crawl_job_id: Unique identifier for this crawl job
        max_depth: Maximum depth to crawl
        allowed_domains: Domains to restrict crawling to
        blacklisted_extensions: File extensions to skip
        timeout: HTTP request timeout
    
    Returns:
        Dict with crawl results or skip notification
    """
    allowed_domains = allowed_domains or []
    blacklisted_extensions = blacklisted_extensions or []
    
    # Redis keys for this crawl job
    visited_key = f"crawl:{crawl_job_id}:visited"
    results_key = f"crawl:{crawl_job_id}:results"
    stats_key = f"crawl:{crawl_job_id}:stats"
    
    # Atomic check-and-add operation
    # Redis SADD returns 1 if element was added (new), 0 if already existed
    was_new = redis_client.sadd(visited_key, url)
    
    if not was_new:
        # Another worker already claimed this URL
        logger.debug(f"URL already being processed: {url}")
        return {'skipped': True, 'url': url, 'reason': 'already_visited'}
    
    # We're the only worker processing this URL
    worker_id = self.request.id[:8] if self.request.id else 'unknown'
    logger.info(f"[Worker {worker_id}] Crawling: {url} (depth {depth})")
    
    try:
        # Make HTTP request
        start_time = time.time()
        response = requests.get(url, timeout=timeout, allow_redirects=True)
        request_time = time.time() - start_time
        
        # Extract basic data
        domain = urlparse(url).netloc
        content_size = len(response.content)
        title = None
        new_links = []
        
        # Process HTML content
        content_type = response.headers.get('content-type', '').lower()
        if 'text/html' in content_type and response.status_code == 200:
            html_content = response.text
            title = extract_title_from_html(html_content)
            
            # Extract links if we haven't reached max depth
            if depth < max_depth:
                all_links = extract_links_from_html(html_content, url)
                
                # Filter links and submit new crawl tasks
                for link in all_links:
                    if should_crawl_url(link, allowed_domains, blacklisted_extensions):
                        # Submit new distributed crawl task
                        crawl_distributed_url.delay(
                            link, depth + 1, crawl_job_id, max_depth, 
                            allowed_domains, blacklisted_extensions, timeout
                        )
                        new_links.append(link)
        
        # Create result object
        result = {
            'url': url,
            'status_code': response.status_code,
            'content_size': content_size,
            'title': title,
            'depth': depth,
            'domain': domain,
            'timestamp': datetime.utcnow().isoformat(),
            'request_time': round(request_time, 3),
            'new_links_found': len(new_links),
            'worker_id': worker_id
        }
        
        # Store result in Redis
        redis_client.hset(results_key, url, json.dumps(result))
        
        # Update statistics
        redis_client.hincrby(stats_key, 'total_urls_crawled', 1)
        redis_client.hincrby(stats_key, f'status_{response.status_code}', 1)
        redis_client.hincrby(stats_key, f'domain_{domain}', 1)
        
        if response.status_code >= 400:
            redis_client.hincrby(stats_key, 'total_errors', 1)
        
        logger.info(f"[Worker {worker_id}] ✓ {url} ({response.status_code}) - "
                   f"{content_size} bytes, found {len(new_links)} links")
        
        return result
        
    except requests.exceptions.RequestException as e:
        # Network/HTTP error - remove from visited set to allow retry
        redis_client.srem(visited_key, url)
        
        error_result = {
            'url': url,
            'status_code': 999,  # Custom error code
            'content_size': 0,
            'title': None,
            'depth': depth,
            'domain': urlparse(url).netloc,
            'timestamp': datetime.utcnow().isoformat(),
            'error': str(e),
            'new_links_found': 0,
            'worker_id': worker_id
        }
        
        # Store error result
        redis_client.hset(results_key, url, json.dumps(error_result))
        redis_client.hincrby(stats_key, 'total_errors', 1)
        redis_client.hincrby(stats_key, 'status_999', 1)
        
        logger.warning(f"[Worker {worker_id}] ❌ Error crawling {url}: {str(e)}")
        return error_result
        
    except Exception as e:
        # Unexpected error - remove from visited set
        redis_client.srem(visited_key, url)
        logger.error(f"[Worker {worker_id}] 💥 Unexpected error crawling {url}: {str(e)}")
        raise  # Re-raise for Celery to handle


@celery_app.task(bind=True, name='start_distributed_crawl')
def start_distributed_crawl(self, crawl_request_dict: Dict[str, Any], crawl_job_id: str):
    """
    Initiate a distributed crawl by submitting the first URL task
    
    Args:
        crawl_request_dict: CrawlRequest parameters
        crawl_job_id: Unique identifier for this crawl job
    
    Returns:
        Job initiation confirmation
    """
    crawl_request = CrawlRequest(**crawl_request_dict)
    
    # Initialize crawl job metadata in Redis
    job_key = f"crawl:{crawl_job_id}:metadata"
    redis_client.hset(job_key, mapping={
        'status': 'running',
        'start_time': datetime.utcnow().isoformat(),
        'start_url': crawl_request.start_url,
        'max_depth': crawl_request.max_depth,
        'allowed_domains': json.dumps(crawl_request.allowed_domains),
        'blacklisted_extensions': json.dumps(crawl_request.blacklisted_extensions)
    })
    
    # Submit first URL for distributed crawling
    crawl_distributed_url.delay(
        url=crawl_request.start_url,
        depth=0,
        crawl_job_id=crawl_job_id,
        max_depth=crawl_request.max_depth,
        allowed_domains=crawl_request.allowed_domains,
        blacklisted_extensions=crawl_request.blacklisted_extensions
    )
    
    logger.info(f"Started distributed crawl {crawl_job_id} from {crawl_request.start_url}")
    return {
        'job_id': crawl_job_id,
        'status': 'initiated',
        'start_url': crawl_request.start_url,
        'message': 'Distributed crawl started - workers will process URLs concurrently'
    }


@celery_app.task(bind=True, name='crawl_task')
def crawl_task(self, crawl_request_dict: Dict[str, Any]):
    """
    Celery task to perform web crawling
    
    Args:
        crawl_request_dict: Dictionary representation of CrawlRequest
        
    Returns:
        Dictionary representation of CrawlResult
    """
    try:
        # Update task state to indicate processing has started
        self.update_state(
            state='PROGRESS',
            meta={'status': 'Starting crawl', 'progress': 0}
        )
        
        # Convert dict back to CrawlRequest
        crawl_request = CrawlRequest(**crawl_request_dict)
        
        logger.info(f"Starting crawl task for {crawl_request.start_url}")
        
        # Create crawler instance
        crawler = WebCrawler(max_concurrent_requests=5)
        
        # Run the async crawler in this thread
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        
        try:
            # Update progress
            self.update_state(
                state='PROGRESS',
                meta={'status': 'Crawling in progress', 'progress': 50}
            )
            
            # Execute the crawl
            result = loop.run_until_complete(crawler.crawl(crawl_request))
            
            # Update final progress
            self.update_state(
                state='PROGRESS',
                meta={
                    'status': 'Crawl completed', 
                    'progress': 100,
                    'urls_crawled': result.statistics.total_urls_crawled
                }
            )
            
            logger.info(
                f"Completed crawl task for {crawl_request.start_url} - "
                f"Found {result.statistics.total_urls_crawled} URLs"
            )
            
            return result.to_dict()
            
        finally:
            loop.close()
            
    except Exception as exc:
        logger.error(f"Crawl task failed: {str(exc)}")
        
        # Update task state to indicate failure
        self.update_state(
            state='FAILURE',
            meta={'error': str(exc), 'status': 'Failed'}
        )
        
        raise exc


@celery_app.task(name='health_check')
def health_check():
    """Simple health check task for Celery workers"""
    return {"status": "healthy", "message": "Celery worker is running"}


def get_task_status(task_id: str) -> Dict[str, Any]:
    """
    Get the status of a Celery task
    
    Args:
        task_id: Celery task ID
        
    Returns:
        Dictionary with task status information
    """
    try:
        result = AsyncResult(task_id, app=celery_app)
        
        if result.state == 'PENDING':
            return {
                'status': 'PENDING',
                'message': 'Task is waiting to be processed'
            }
        elif result.state == 'PROGRESS':
            return {
                'status': 'PROGRESS',
                'progress': result.info,
                'message': 'Task is in progress'
            }
        elif result.state == 'SUCCESS':
            return {
                'status': 'SUCCESS',
                'result': result.result,
                'message': 'Task completed successfully'
            }
        elif result.state == 'FAILURE':
            return {
                'status': 'FAILURE',
                'error': str(result.info),
                'message': 'Task failed'
            }
        else:
            return {
                'status': result.state,
                'message': f'Task is in state: {result.state}'
            }
            
    except Exception as e:
        logger.error(f"Error getting task status: {str(e)}")
        return {
            'status': 'ERROR',
            'error': str(e),
            'message': 'Error retrieving task status'
        }


def get_task_result(task_id: str) -> Dict[str, Any]:
    """
    Get the result of a completed Celery task
    
    Args:
        task_id: Celery task ID
        
    Returns:
        Dictionary with task result or error information
    """
    try:
        result = AsyncResult(task_id, app=celery_app)
        
        if result.state == 'SUCCESS':
            return {
                'status': 'SUCCESS',
                'result': result.result
            }
        elif result.state == 'FAILURE':
            return {
                'status': 'FAILURE',
                'error': str(result.info)
            }
        elif result.state == 'PENDING':
            return {
                'status': 'PENDING',
                'message': 'Task is still being processed'
            }
        else:
            return {
                'status': result.state,
                'info': result.info
            }
            
    except Exception as e:
        logger.error(f"Error getting task result: {str(e)}")
        return {
            'status': 'ERROR',
            'error': str(e)
        }


def revoke_task(task_id: str, terminate: bool = False) -> bool:
    """
    Revoke (cancel) a Celery task
    
    Args:
        task_id: Celery task ID
        terminate: Whether to terminate the task if it's already running
        
    Returns:
        Boolean indicating success
    """
    try:
        celery_app.control.revoke(task_id, terminate=terminate)
        logger.info(f"Revoked task {task_id} (terminate={terminate})")
        return True
    except Exception as e:
        logger.error(f"Error revoking task {task_id}: {str(e)}")
        return False


def get_distributed_crawl_status(crawl_job_id: str) -> Dict[str, Any]:
    """
    Get status of a distributed crawl job
    
    Args:
        crawl_job_id: Unique identifier for the crawl job
        
    Returns:
        Dictionary with crawl status and progress
    """
    try:
        # Get job metadata
        job_key = f"crawl:{crawl_job_id}:metadata"
        metadata = redis_client.hgetall(job_key)
        
        if not metadata:
            return {'error': 'Crawl job not found', 'job_id': crawl_job_id}
        
        # Get statistics
        stats_key = f"crawl:{crawl_job_id}:stats"
        stats = redis_client.hgetall(stats_key)
        
        # Get visited URLs count
        visited_key = f"crawl:{crawl_job_id}:visited"
        visited_count = redis_client.scard(visited_key)
        
        # Get results count
        results_key = f"crawl:{crawl_job_id}:results"
        results_count = redis_client.hlen(results_key)
        
        # Determine actual status with completion detection
        current_status = metadata.get('status', 'unknown')
        
        if current_status == 'running':
            # Check if crawl is actually complete
            # A crawl is complete when:
            # 1. All visited URLs have results (visited_count == results_count)
            # 2. No active Celery tasks for distributed URLs (we can't check this directly,
            #    but if results stopped growing, it's likely complete)
            
            # Enhanced completion detection logic
            if visited_count > 0 and results_count > 0:
                # Check if crawl appears stalled (no active queue + reasonable results)
                # Use a more flexible approach: if we have results and visited URLs are close
                # to results count, and total_crawled matches one of them, likely done
                total_crawled = int(stats.get('total_urls_crawled', 0))
                
                # Crawl is complete if:
                # - We have processed URLs (total_crawled > 0)
                # - Results count is reasonable (> 0)
                # - The numbers are consistent (total_crawled matches visited or results approximately)
                if (total_crawled > 0 and results_count > 0 and 
                    abs(total_crawled - visited_count) <= 1):  # Allow small discrepancy
                    current_status = 'completed'
                    
                    # Set end_time if not already set (first time detecting completion)
                    if not metadata.get('end_time'):
                        from datetime import datetime
                        end_time = datetime.utcnow().isoformat()
                        redis_client.hset(job_key, 'end_time', end_time)
                        redis_client.hset(job_key, 'status', 'completed')
                        metadata['end_time'] = end_time  # Update local copy
        
        result = {
            'job_id': crawl_job_id,
            'status': current_status,
            'start_url': metadata.get('start_url'),
            'start_time': metadata.get('start_time'),
            'max_depth': int(metadata.get('max_depth', 0)),
            'progress': {
                'urls_visited': visited_count,
                'results_stored': results_count,
                'total_crawled': int(stats.get('total_urls_crawled', 0)),
                'total_errors': int(stats.get('total_errors', 0))
            },
            'domains_found': [
                key.replace('domain_', '') for key in stats.keys() 
                if key.startswith('domain_')
            ]
        }
        
        # Add end_time if job is completed
        if current_status == 'completed' and metadata.get('end_time'):
            result['end_time'] = metadata.get('end_time')
            
        return result
        
    except Exception as e:
        logger.error(f"Error getting crawl status for {crawl_job_id}: {str(e)}")
        return {'error': str(e), 'job_id': crawl_job_id}


def get_distributed_crawl_results(crawl_job_id: str, limit: int = None) -> Dict[str, Any]:
    """
    Get results from a distributed crawl job
    
    Args:
        crawl_job_id: Unique identifier for the crawl job
        limit: Optional limit on number of results to return
        
    Returns:
        Dictionary with crawl results and statistics
    """
    try:
        # Get job metadata
        job_key = f"crawl:{crawl_job_id}:metadata"
        metadata = redis_client.hgetall(job_key)
        
        if not metadata:
            return {'error': 'Crawl job not found', 'job_id': crawl_job_id}
        
        # Get all results
        results_key = f"crawl:{crawl_job_id}:results"
        raw_results = redis_client.hgetall(results_key)
        
        # Parse JSON results
        crawled_urls = []
        for url, result_json in raw_results.items():
            try:
                result = json.loads(result_json)
                crawled_urls.append(result)
            except json.JSONDecodeError:
                logger.warning(f"Failed to parse result for URL: {url}")
        
        # Sort by timestamp
        crawled_urls.sort(key=lambda x: x.get('timestamp', ''))
        
        # Apply limit if specified
        if limit:
            crawled_urls = crawled_urls[:limit]
        
        # Get statistics
        stats_key = f"crawl:{crawl_job_id}:stats"
        stats = redis_client.hgetall(stats_key)
        
        # Build status code distribution
        status_code_stats = {}
        domain_stats = {}
        
        for key, value in stats.items():
            if key.startswith('status_'):
                status_code = key.replace('status_', '')
                status_code_stats[int(status_code)] = int(value)
            elif key.startswith('domain_'):
                domain = key.replace('domain_', '')
                domain_stats[domain] = int(value)
        
        return {
            'job_id': crawl_job_id,
            'request_params': {
                'start_url': metadata.get('start_url'),
                'max_depth': int(metadata.get('max_depth', 0)),
                'allowed_domains': json.loads(metadata.get('allowed_domains', '[]')),
                'blacklisted_extensions': json.loads(metadata.get('blacklisted_extensions', '[]'))
            },
            'crawled_urls': crawled_urls,
            'statistics': {
                'total_urls_crawled': int(stats.get('total_urls_crawled', 0)),
                'total_errors': int(stats.get('total_errors', 0)),
                'status_code_stats': status_code_stats,
                'domain_stats': domain_stats
            },
            'metadata': {
                'start_time': metadata.get('start_time'),
                'end_time': metadata.get('end_time'),
                'crawl_type': 'distributed',
                'total_results_available': len(crawled_urls)
            }
        }
        
    except Exception as e:
        logger.error(f"Error getting crawl results for {crawl_job_id}: {str(e)}")
        return {'error': str(e), 'job_id': crawl_job_id}


def cleanup_distributed_crawl(crawl_job_id: str) -> bool:
    """
    Clean up Redis data for a completed crawl job
    
    Args:
        crawl_job_id: Unique identifier for the crawl job
        
    Returns:
        True if cleanup successful, False otherwise
    """
    try:
        keys_to_delete = [
            f"crawl:{crawl_job_id}:metadata",
            f"crawl:{crawl_job_id}:visited", 
            f"crawl:{crawl_job_id}:results",
            f"crawl:{crawl_job_id}:stats"
        ]
        
        deleted = redis_client.delete(*keys_to_delete)
        logger.info(f"Cleaned up {deleted} Redis keys for crawl job {crawl_job_id}")
        return True
        
    except Exception as e:
        logger.error(f"Error cleaning up crawl job {crawl_job_id}: {str(e)}")
        return False


# Celery beat schedule for periodic tasks (if needed)
celery_app.conf.beat_schedule = {
    'health-check-every-5-minutes': {
        'task': 'health_check',
        'schedule': 300.0,  # 5 minutes
    },
}


if __name__ == '__main__':
    # Start Celery worker
    celery_app.start()