"""
CrawlerAI - High-performance async web crawler
"""

__version__ = "0.1.0"
__author__ = "Stephen Estrada"
__email__ = "stephen@example.com"

from .models import URLData, CrawlRequest, CrawlResult, CrawlStatistics
from .crawler import WebCrawler, SyncWebCrawler, CrawlerInterface

__all__ = [
    "URLData",
    "CrawlRequest", 
    "CrawlResult",
    "CrawlStatistics",
    "WebCrawler",
    "SyncWebCrawler", 
    "CrawlerInterface"
]