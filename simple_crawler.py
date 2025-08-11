#!/usr/bin/env python3
"""
Simple Web Crawler - BFS Implementation
Built for Specular Cybersecurity Take-Home Challenge

This crawler uses a Breadth-First Search algorithm to systematically
discover and analyze web pages for cybersecurity reconnaissance.

Key Design Decisions:
1. BFS Algorithm: Natural fit for max-depth requirement
2. requests + BeautifulSoup: Simple, reliable, well-tested
3. In-memory storage: Appropriate for interview scope
4. Clear error handling: Production-like robustness
"""

import argparse
import logging
import sys
import time
from collections import deque
from typing import Dict, List, Set, Optional, Tuple
from urllib.parse import urljoin, urlparse
from dataclasses import dataclass, field
from datetime import datetime

import requests
from bs4 import BeautifulSoup

# Configure logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)


@dataclass
class CrawlResult:
    """Data structure for each crawled URL"""
    url: str
    status_code: int
    content_size: int
    title: Optional[str]
    depth: int
    domain: str
    timestamp: datetime = field(default_factory=datetime.now)
    error: Optional[str] = None


@dataclass
class CrawlStatistics:
    """Final crawl statistics"""
    total_urls_crawled: int = 0
    total_errors: int = 0
    status_code_distribution: Dict[int, int] = field(default_factory=dict)
    domain_distribution: Dict[str, int] = field(default_factory=dict)
    crawl_duration: float = 0.0


class SimpleCrawler:
    """
    Simple BFS Web Crawler for Cybersecurity Reconnaissance
    
    Algorithm:
    1. Start with initial URL at depth 0
    2. Use BFS queue to process URLs layer by layer
    3. For each URL: fetch, analyze, extract links
    4. Apply filtering (domain whitelist, extension blacklist)
    5. Continue until queue empty or max depth reached
    """
    
    def __init__(self, max_depth: int = 2, allowed_domains: List[str] = None, 
                 blacklisted_extensions: List[str] = None, timeout: int = 10):
        self.max_depth = max_depth
        self.allowed_domains = set(allowed_domains or [])
        self.blacklisted_extensions = set(ext.lower() for ext in (blacklisted_extensions or []))
        self.timeout = timeout
        
        # BFS data structures
        self.queue: deque = deque()  # (url, depth) tuples
        self.visited: Set[str] = set()  # URLs already processed
        self.results: List[CrawlResult] = []
        
        # HTTP session for connection reuse
        self.session = requests.Session()
        self.session.headers.update({
            'User-Agent': 'CrawlerAI/1.0 (Cybersecurity Research Bot)'
        })
    
    def should_crawl_url(self, url: str) -> bool:
        """
        Apply filtering rules to determine if URL should be crawled
        
        Filters:
        1. Domain whitelist (if specified)
        2. Extension blacklist
        3. Already visited check
        """
        parsed = urlparse(url)
        
        # Domain filtering
        if self.allowed_domains and parsed.netloc not in self.allowed_domains:
            logger.debug(f"Skipping {url} - domain not in allowed list")
            return False
        
        # Extension blacklist
        path = parsed.path.lower()
        if any(path.endswith(ext) for ext in self.blacklisted_extensions):
            logger.debug(f"Skipping {url} - blacklisted extension")
            return False
        
        # Already visited
        if url in self.visited:
            logger.debug(f"Skipping {url} - already visited")
            return False
        
        return True
    
    def extract_links(self, html_content: str, base_url: str) -> List[str]:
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
    
    def extract_title(self, html_content: str) -> Optional[str]:
        """Extract page title from HTML content"""
        try:
            soup = BeautifulSoup(html_content, 'html.parser')
            title_tag = soup.find('title')
            return title_tag.get_text().strip() if title_tag else None
        except Exception:
            return None
    
    def crawl_url(self, url: str, depth: int) -> CrawlResult:
        """
        Crawl a single URL and return results
        
        This is the core function that:
        1. Makes HTTP request
        2. Captures response data
        3. Extracts title and links
        4. Handles errors gracefully
        """
        logger.info(f"Crawling: {url} (depth {depth})")
        
        try:
            response = self.session.get(url, timeout=self.timeout, allow_redirects=True)
            
            # Extract basic data
            domain = urlparse(url).netloc
            content_size = len(response.content)
            
            # Extract title if HTML content
            title = None
            new_links = []
            
            content_type = response.headers.get('content-type', '').lower()
            if 'text/html' in content_type:
                html_content = response.text
                title = self.extract_title(html_content)
                
                # Only extract links if we haven't reached max depth
                if depth < self.max_depth:
                    new_links = self.extract_links(html_content, url)
            
            result = CrawlResult(
                url=url,
                status_code=response.status_code,
                content_size=content_size,
                title=title,
                depth=depth,
                domain=domain
            )
            
            # Queue new links for crawling
            for link in new_links:
                if self.should_crawl_url(link):
                    self.queue.append((link, depth + 1))
            
            return result
            
        except requests.exceptions.RequestException as e:
            # Network/HTTP errors
            error_msg = f"Request failed: {str(e)}"
            logger.warning(f"Error crawling {url}: {error_msg}")
            
            return CrawlResult(
                url=url,
                status_code=999,  # Custom error code
                content_size=0,
                title=None,
                depth=depth,
                domain=urlparse(url).netloc,
                error=error_msg
            )
        
        except Exception as e:
            # Unexpected errors
            error_msg = f"Unexpected error: {str(e)}"
            logger.error(f"Unexpected error crawling {url}: {error_msg}")
            
            return CrawlResult(
                url=url,
                status_code=999,
                content_size=0,
                title=None,
                depth=depth,
                domain=urlparse(url).netloc,
                error=error_msg
            )
    
    def crawl(self, start_url: str) -> CrawlStatistics:
        """
        Main crawling function using BFS algorithm
        
        Algorithm:
        1. Initialize queue with start URL
        2. While queue not empty:
           - Dequeue next URL
           - Crawl it (fetch, analyze, extract links)
           - Mark as visited
           - Queue new links if under max depth
        3. Calculate final statistics
        """
        logger.info(f"Starting crawl from {start_url} (max depth: {self.max_depth})")
        start_time = time.time()
        
        # Initialize BFS
        self.queue.append((start_url, 0))
        
        # BFS crawling loop
        while self.queue:
            current_url, current_depth = self.queue.popleft()
            
            # Skip if already visited (shouldn't happen with our filtering, but safety check)
            if current_url in self.visited:
                continue
            
            # Mark as visited before crawling
            self.visited.add(current_url)
            
            # Crawl the URL
            result = self.crawl_url(current_url, current_depth)
            self.results.append(result)
            
            logger.info(f"✓ Crawled: {current_url} ({result.status_code}) - {result.content_size} bytes")
        
        # Calculate statistics
        end_time = time.time()
        stats = self._calculate_statistics(end_time - start_time)
        
        logger.info(f"Crawl completed: {stats.total_urls_crawled} URLs in {stats.crawl_duration:.2f}s")
        return stats
    
    def _calculate_statistics(self, duration: float) -> CrawlStatistics:
        """Calculate final crawl statistics"""
        stats = CrawlStatistics(crawl_duration=duration)
        
        for result in self.results:
            stats.total_urls_crawled += 1
            
            # Count errors (status 999 or >= 400)
            if result.status_code >= 400:
                stats.total_errors += 1
            
            # Status code distribution
            stats.status_code_distribution[result.status_code] = (
                stats.status_code_distribution.get(result.status_code, 0) + 1
            )
            
            # Domain distribution
            stats.domain_distribution[result.domain] = (
                stats.domain_distribution.get(result.domain, 0) + 1
            )
        
        return stats
    
    def print_results(self, stats: CrawlStatistics):
        """Print comprehensive crawl results"""
        print("\n" + "="*80)
        print("CRAWL RESULTS - CYBERSECURITY RECONNAISSANCE")
        print("="*80)
        
        print(f"\n📊 SUMMARY:")
        print(f"  • Total URLs crawled: {stats.total_urls_crawled}")
        print(f"  • Total errors: {stats.total_errors}")
        print(f"  • Crawl duration: {stats.crawl_duration:.2f} seconds")
        print(f"  • Average speed: {stats.total_urls_crawled/stats.crawl_duration:.2f} URLs/sec")
        
        print(f"\n📈 STATUS CODE DISTRIBUTION:")
        for status_code, count in sorted(stats.status_code_distribution.items()):
            status_name = {
                200: "OK", 301: "Moved Permanently", 302: "Found", 
                403: "Forbidden", 404: "Not Found", 500: "Server Error",
                999: "Crawl Error"
            }.get(status_code, "Unknown")
            print(f"  • {status_code} ({status_name}): {count}")
        
        print(f"\n🌐 DOMAIN DISTRIBUTION:")
        for domain, count in sorted(stats.domain_distribution.items(), key=lambda x: x[1], reverse=True):
            print(f"  • {domain}: {count} URLs")
        
        print(f"\n📋 DETAILED URL LIST:")
        for i, result in enumerate(self.results, 1):
            error_indicator = " ❌" if result.error else ""
            title_info = f" | {result.title}" if result.title else ""
            print(f"  {i:3d}. [{result.status_code}] {result.url} ({result.content_size} bytes, depth {result.depth}){title_info}{error_indicator}")


def main():
    """Command-line interface"""
    parser = argparse.ArgumentParser(
        description="Simple Web Crawler for Cybersecurity Reconnaissance",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  python simple_crawler.py https://example.com --max-depth 2
  python simple_crawler.py https://docs.python.org --max-depth 3 --domains docs.python.org
  python simple_crawler.py https://site.com --blacklist .jpg .css .js --max-depth 1
        """
    )
    
    parser.add_argument('start_url', help='Starting URL to crawl')
    parser.add_argument('--max-depth', '-d', type=int, default=2, 
                       help='Maximum crawl depth (default: 2)')
    parser.add_argument('--domains', '-D', nargs='*', default=[],
                       help='Allowed domains (default: no restriction)')
    parser.add_argument('--blacklist', '-b', nargs='*', 
                       default=['.jpg', '.jpeg', '.png', '.gif', '.css', '.js', '.ico'],
                       help='Blacklisted file extensions (default: common static files)')
    parser.add_argument('--timeout', '-t', type=int, default=10,
                       help='HTTP request timeout in seconds (default: 10)')
    parser.add_argument('--verbose', '-v', action='store_true',
                       help='Enable verbose logging')
    
    args = parser.parse_args()
    
    if args.verbose:
        logging.getLogger().setLevel(logging.DEBUG)
    
    # Create and run crawler
    crawler = SimpleCrawler(
        max_depth=args.max_depth,
        allowed_domains=args.domains,
        blacklisted_extensions=args.blacklist,
        timeout=args.timeout
    )
    
    try:
        stats = crawler.crawl(args.start_url)
        crawler.print_results(stats)
        
    except KeyboardInterrupt:
        print("\n\nCrawl interrupted by user")
        if crawler.results:
            stats = crawler._calculate_statistics(0)
            crawler.print_results(stats)
        sys.exit(1)
    
    except Exception as e:
        logger.error(f"Crawl failed: {str(e)}")
        sys.exit(1)


if __name__ == "__main__":
    main()