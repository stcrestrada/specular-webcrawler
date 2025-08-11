import asyncio
import logging
from abc import ABC, abstractmethod
from typing import List, Set, Optional
from urllib.parse import urljoin, urlparse
from collections import deque

import aiohttp
import requests
from bs4 import BeautifulSoup

from .models import URLData, CrawlRequest, CrawlResult


class CrawlerInterface(ABC):
    """Abstract interface for web crawlers"""
    
    @abstractmethod
    async def crawl(self, request: CrawlRequest) -> CrawlResult:
        """Crawl website and return results"""
        pass


class WebCrawler(CrawlerInterface):
    """High-performance async web crawler implementation"""
    
    def __init__(self, max_concurrent_requests: int = 10):
        self.max_concurrent_requests = max_concurrent_requests
        self.logger = logging.getLogger(__name__)
        
    async def crawl(self, request: CrawlRequest) -> CrawlResult:
        """Main crawl orchestration method"""
        result = CrawlResult(request_params=request)
        visited_urls: Set[str] = set()
        url_queue = deque([(request.start_url, 0)])  # (url, depth)
        
        connector = aiohttp.TCPConnector(limit=self.max_concurrent_requests)
        timeout = aiohttp.ClientTimeout(total=30)
        
        async with aiohttp.ClientSession(connector=connector, timeout=timeout) as session:
            while url_queue:
                current_batch = []
                
                # Create batch of URLs to process concurrently
                for _ in range(min(self.max_concurrent_requests, len(url_queue))):
                    if not url_queue:
                        break
                    current_batch.append(url_queue.popleft())
                
                # Process batch concurrently
                tasks = [
                    self._process_url(session, url, depth, request, visited_urls, url_queue, result)
                    for url, depth in current_batch
                ]
                
                await asyncio.gather(*tasks, return_exceptions=True)
        
        return result
    
    async def _process_url(
        self, 
        session: aiohttp.ClientSession,
        url: str,
        depth: int,
        request: CrawlRequest,
        visited_urls: Set[str],
        url_queue: deque,
        result: CrawlResult
    ):
        """Process a single URL"""
        # Skip if already visited or filtered out
        if url in visited_urls or not request.should_crawl_url(url):
            return
            
        visited_urls.add(url)
        
        try:
            async with session.get(url) as response:
                content = await response.read()
                
                # Create URL data record
                url_data = URLData(
                    url=url,
                    status_code=response.status,
                    content_size=len(content),
                    content_title=self._extract_title(content),
                    depth=depth,
                    domain=urlparse(url).netloc
                )
                
                result.add_url_data(url_data)
                
                # Extract links if successful response and not at max depth
                if (response.status == 200 and 
                    depth < request.max_depth and 
                    self._is_html_content(response.headers)):
                    
                    new_urls = self._extract_links(url, content)
                    for new_url in new_urls:
                        if new_url not in visited_urls and request.should_crawl_url(new_url):
                            url_queue.append((new_url, depth + 1))
                
                self.logger.info(f"Crawled: {url} ({response.status}) - {len(content)} bytes")
                
        except Exception as e:
            # Create error record
            error_data = URLData(
                url=url,
                status_code=0,  # Use 0 to indicate connection/timeout error
                content_size=0,
                content_title=None,
                depth=depth,
                domain=urlparse(url).netloc
            )
            result.add_url_data(error_data)
            self.logger.error(f"Error crawling {url}: {str(e)}")
    
    def _extract_title(self, content: bytes) -> Optional[str]:
        """Extract title from HTML content"""
        try:
            soup = BeautifulSoup(content, 'html.parser')
            title_tag = soup.find('title')
            return title_tag.get_text().strip() if title_tag else None
        except Exception:
            return None
    
    def _extract_links(self, base_url: str, content: bytes) -> List[str]:
        """Extract all valid links from HTML content"""
        links = []
        try:
            soup = BeautifulSoup(content, 'html.parser')
            
            # Find all anchor tags with href attributes
            for link in soup.find_all('a', href=True):
                href = link['href']
                
                # Convert relative URLs to absolute
                full_url = urljoin(base_url, href)
                
                # Basic URL validation
                if self._is_valid_url(full_url):
                    links.append(full_url)
                    
        except Exception as e:
            self.logger.warning(f"Error extracting links from {base_url}: {str(e)}")
            
        return links
    
    def _is_valid_url(self, url: str) -> bool:
        """Check if URL is valid for crawling"""
        try:
            parsed = urlparse(url)
            return (
                parsed.scheme in ('http', 'https') and 
                parsed.netloc and
                not url.startswith('#') and  # Skip anchors
                not url.startswith('javascript:') and  # Skip JavaScript
                not url.startswith('mailto:')  # Skip email links
            )
        except Exception:
            return False
    
    def _is_html_content(self, headers) -> bool:
        """Check if response contains HTML content"""
        content_type = headers.get('content-type', '').lower()
        return 'text/html' in content_type


class SyncWebCrawler(CrawlerInterface):
    """Synchronous crawler for environments without async support"""
    
    def __init__(self):
        self.logger = logging.getLogger(__name__)
    
    async def crawl(self, request: CrawlRequest) -> CrawlResult:
        """Synchronous crawl implementation"""
        result = CrawlResult(request_params=request)
        visited_urls: Set[str] = set()
        url_queue = deque([(request.start_url, 0)])
        
        session = requests.Session()
        session.headers.update({'User-Agent': 'WebCrawler/1.0'})
        
        while url_queue:
            url, depth = url_queue.popleft()
            
            if url in visited_urls or not request.should_crawl_url(url):
                continue
                
            visited_urls.add(url)
            
            try:
                response = session.get(url, timeout=30)
                
                # Create URL data record
                url_data = URLData.from_response(url, response, depth)
                result.add_url_data(url_data)
                
                # Extract links if successful and not at max depth
                if (response.status_code == 200 and 
                    depth < request.max_depth and
                    'text/html' in response.headers.get('content-type', '')):
                    
                    new_urls = self._extract_links_sync(url, response.content)
                    for new_url in new_urls:
                        if new_url not in visited_urls and request.should_crawl_url(new_url):
                            url_queue.append((new_url, depth + 1))
                
                self.logger.info(f"Crawled: {url} ({response.status_code})")
                
            except Exception as e:
                error_data = URLData(
                    url=url,
                    status_code=0,
                    content_size=0,
                    content_title=None,
                    depth=depth,
                    domain=urlparse(url).netloc
                )
                result.add_url_data(error_data)
                self.logger.error(f"Error crawling {url}: {str(e)}")
        
        session.close()
        return result
    
    def _extract_links_sync(self, base_url: str, content: bytes) -> List[str]:
        """Synchronous link extraction"""
        links = []
        try:
            soup = BeautifulSoup(content, 'html.parser')
            for link in soup.find_all('a', href=True):
                href = link['href']
                full_url = urljoin(base_url, href)
                
                parsed = urlparse(full_url)
                if parsed.scheme in ('http', 'https') and parsed.netloc:
                    links.append(full_url)
                    
        except Exception as e:
            self.logger.warning(f"Error extracting links: {str(e)}")
            
        return links