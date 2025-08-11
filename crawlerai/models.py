from dataclasses import dataclass, field
from datetime import datetime
from typing import List, Dict, Optional, Any
from urllib.parse import urlparse


@dataclass
class URLData:
    """Data captured for each crawled URL"""
    url: str
    status_code: int
    content_size: int  # bytes
    content_title: Optional[str]
    depth: int
    domain: str
    timestamp: datetime = field(default_factory=datetime.utcnow)
    
    # Security analysis fields
    security_findings: Optional[Dict[str, Any]] = None
    threat_intelligence: Optional[Dict[str, Any]] = None
    technologies: List[str] = field(default_factory=list)
    risk_score: int = 0
    
    @classmethod
    def from_response(cls, url: str, response, depth: int) -> 'URLData':
        """Create URLData from HTTP response"""
        domain = urlparse(url).netloc
        title = cls._extract_title(response.content) if hasattr(response, 'content') else None
        
        return cls(
            url=url,
            status_code=response.status_code,
            content_size=len(response.content) if hasattr(response, 'content') else 0,
            content_title=title,
            depth=depth,
            domain=domain
        )
    
    @staticmethod
    def _extract_title(content: bytes) -> Optional[str]:
        """Extract title from HTML content"""
        # Simple title extraction - could be improved with proper HTML parsing
        try:
            content_str = content.decode('utf-8', errors='ignore')
            start = content_str.find('<title>')
            end = content_str.find('</title>')
            if start != -1 and end != -1:
                return content_str[start + 7:end].strip()
        except Exception:
            pass
        return None


@dataclass
class CrawlRequest:
    """Input parameters for crawl operation"""
    start_url: str
    max_depth: int
    allowed_domains: List[str] = field(default_factory=list)
    blacklisted_extensions: List[str] = field(default_factory=lambda: [
        '.jpg', '.jpeg', '.png', '.gif', '.css', '.js', '.ico', '.svg',
        '.pdf', '.zip', '.tar', '.gz', '.mp4', '.mp3', '.avi'
    ])
    
    def should_crawl_url(self, url: str) -> bool:
        """Check if URL should be crawled based on filters"""
        parsed = urlparse(url)
        
        # Check domain restrictions
        if self.allowed_domains and parsed.netloc not in self.allowed_domains:
            return False
            
        # Check blacklisted extensions
        if any(url.lower().endswith(ext.lower()) for ext in self.blacklisted_extensions):
            return False
            
        return True


@dataclass 
class CrawlStatistics:
    """Statistics aggregated from crawl results"""
    total_urls_crawled: int = 0
    total_errors: int = 0
    status_code_stats: Dict[int, int] = field(default_factory=dict)
    domain_stats: Dict[str, int] = field(default_factory=dict)
    
    def update_with_url_data(self, url_data: URLData):
        """Update statistics with new URL data"""
        self.total_urls_crawled += 1
        
        if url_data.status_code >= 400:
            self.total_errors += 1
            
        # Update status code stats
        self.status_code_stats[url_data.status_code] = (
            self.status_code_stats.get(url_data.status_code, 0) + 1
        )
        
        # Update domain stats  
        self.domain_stats[url_data.domain] = (
            self.domain_stats.get(url_data.domain, 0) + 1
        )


@dataclass
class CrawlResult:
    """Complete result of crawl operation"""
    request_params: CrawlRequest
    crawled_urls: List[URLData] = field(default_factory=list)
    statistics: CrawlStatistics = field(default_factory=CrawlStatistics)
    
    def add_url_data(self, url_data: URLData):
        """Add new URL data and update statistics"""
        self.crawled_urls.append(url_data)
        self.statistics.update_with_url_data(url_data)
    
    def to_dict(self) -> Dict:
        """Convert to dictionary for API responses"""
        return {
            'request_params': {
                'start_url': self.request_params.start_url,
                'max_depth': self.request_params.max_depth,
                'allowed_domains': self.request_params.allowed_domains,
                'blacklisted_extensions': self.request_params.blacklisted_extensions
            },
            'crawled_urls': [
                {
                    'url': url.url,
                    'status_code': url.status_code,
                    'content_size': url.content_size,
                    'content_title': url.content_title,
                    'depth': url.depth,
                    'domain': url.domain,
                    'timestamp': url.timestamp.isoformat()
                }
                for url in self.crawled_urls
            ],
            'statistics': {
                'total_urls_crawled': self.statistics.total_urls_crawled,
                'total_errors': self.statistics.total_errors,
                'status_code_stats': self.statistics.status_code_stats,
                'domain_stats': self.statistics.domain_stats
            }
        }