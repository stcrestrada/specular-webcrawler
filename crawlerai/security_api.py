"""
Security-focused API endpoints for threat intelligence and vulnerability assessment
"""

from typing import List, Dict, Optional
from fastapi import APIRouter, HTTPException, BackgroundTasks
from pydantic import BaseModel, HttpUrl
import uuid

from .models import CrawlRequest, URLData
from .security_analyzer import SecurityAnalyzer, ThreatIntelligenceCollector
from .crawler import WebCrawler

router = APIRouter(prefix="/security", tags=["Security Intelligence"])

# In-memory storage for demo (use Redis/database in production)
security_jobs: Dict[str, dict] = {}


class SecurityCrawlRequest(BaseModel):
    """Security-focused crawl request"""
    start_url: HttpUrl
    max_depth: int = 2
    allowed_domains: List[str] = []
    
    # Security-specific options
    enable_vulnerability_scan: bool = True
    enable_threat_intelligence: bool = True
    enable_technology_detection: bool = True
    risk_threshold: int = 50  # Only return URLs above this risk score
    
    class Config:
        json_schema_extra = {
            "example": {
                "start_url": "https://suspicious-domain.com",
                "max_depth": 3,
                "allowed_domains": ["suspicious-domain.com"],
                "enable_vulnerability_scan": True,
                "enable_threat_intelligence": True,
                "enable_technology_detection": True,
                "risk_threshold": 30
            }
        }


class ThreatIntelRequest(BaseModel):
    """Request for threat intelligence analysis of specific URLs"""
    urls: List[HttpUrl]
    deep_analysis: bool = True
    
    class Config:
        json_schema_extra = {
            "example": {
                "urls": [
                    "https://example.com/admin",
                    "https://suspicious-site.com"
                ],
                "deep_analysis": True
            }
        }


@router.post("/scan")
async def security_scan(
    request: SecurityCrawlRequest,
    background_tasks: BackgroundTasks
):
    """
    Perform security-focused web crawling with vulnerability assessment
    
    This endpoint is designed for:
    - Asset discovery and attack surface mapping
    - Vulnerability identification 
    - Technology fingerprinting
    - Threat intelligence collection
    """
    job_id = str(uuid.uuid4())
    
    # Convert to internal crawl request
    crawl_request = CrawlRequest(
        start_url=str(request.start_url),
        max_depth=request.max_depth,
        allowed_domains=request.allowed_domains,
        blacklisted_extensions=[]  # Don't filter for security scanning
    )
    
    # Store job info
    security_jobs[job_id] = {
        "status": "pending",
        "request": request.dict(),
        "crawl_request": crawl_request.__dict__,
        "security_options": {
            "vulnerability_scan": request.enable_vulnerability_scan,
            "threat_intelligence": request.enable_threat_intelligence,
            "technology_detection": request.enable_technology_detection,
            "risk_threshold": request.risk_threshold
        }
    }
    
    # Start security crawl in background
    background_tasks.add_task(run_security_crawl, job_id, crawl_request, request)
    
    return {
        "job_id": job_id,
        "status": "pending",
        "message": "Security scan initiated",
        "target": str(request.start_url),
        "scan_types": {
            "vulnerability_scan": request.enable_vulnerability_scan,
            "threat_intelligence": request.enable_threat_intelligence,
            "technology_detection": request.enable_technology_detection
        }
    }


@router.post("/threat-intel")
async def analyze_threat_intelligence(request: ThreatIntelRequest):
    """
    Analyze specific URLs for threat intelligence indicators
    
    Useful for:
    - IOC (Indicators of Compromise) analysis
    - Threat actor profiling
    - Malicious domain assessment
    """
    
    analyzer = SecurityAnalyzer()
    threat_collector = ThreatIntelligenceCollector()
    results = []
    
    for url in request.urls:
        try:
            # Perform single-URL analysis (not full crawl)
            import requests
            response = requests.get(str(url), timeout=10, verify=False)
            content = response.content
            
            # Security analysis
            security_findings = analyzer.analyze_url(str(url), response, content)
            
            # Threat intelligence
            content_str = content.decode('utf-8', errors='ignore')
            iocs = threat_collector.extract_iocs(content_str)
            threat_assessment = threat_collector.assess_threat_level(content_str, str(url))
            
            results.append({
                "url": str(url),
                "status_code": response.status_code,
                "security_findings": {
                    "risk_score": security_findings.risk_score,
                    "technologies": security_findings.technologies,
                    "risk_factors": security_findings.risk_factors,
                    "exposed_endpoints": security_findings.exposed_endpoints,
                    "missing_security_headers": security_findings.missing_security_headers
                },
                "threat_intelligence": {
                    "threat_level": threat_assessment["threat_level"],
                    "threat_score": threat_assessment["threat_score"],
                    "indicators": threat_assessment["indicators"],
                    "iocs": iocs
                }
            })
            
        except Exception as e:
            results.append({
                "url": str(url),
                "error": str(e),
                "status": "failed"
            })
    
    return {
        "analysis_results": results,
        "summary": {
            "total_analyzed": len(request.urls),
            "successful": len([r for r in results if "error" not in r]),
            "high_risk_count": len([r for r in results if r.get("threat_intelligence", {}).get("threat_level") == "HIGH"])
        }
    }


@router.get("/scan/{job_id}/status")
async def get_security_scan_status(job_id: str):
    """Get status of security scan job"""
    
    if job_id not in security_jobs:
        raise HTTPException(status_code=404, detail="Security scan job not found")
    
    job = security_jobs[job_id]
    return {
        "job_id": job_id,
        "status": job["status"],
        "target": job["request"]["start_url"],
        "progress": job.get("progress", {}),
        "error": job.get("error")
    }


@router.get("/scan/{job_id}/results")
async def get_security_scan_results(job_id: str):
    """Get detailed security scan results"""
    
    if job_id not in security_jobs:
        raise HTTPException(status_code=404, detail="Security scan job not found")
    
    job = security_jobs[job_id]
    
    if job["status"] != "completed":
        raise HTTPException(status_code=202, detail="Security scan still in progress")
    
    results = job.get("results", {})
    
    # Filter results by risk threshold
    risk_threshold = job["security_options"]["risk_threshold"]
    high_risk_urls = [
        url for url in results.get("crawled_urls", [])
        if url.get("risk_score", 0) >= risk_threshold
    ]
    
    return {
        "scan_summary": {
            "target": job["request"]["start_url"],
            "total_urls_scanned": len(results.get("crawled_urls", [])),
            "high_risk_urls": len(high_risk_urls),
            "technologies_detected": list(set(
                tech for url in results.get("crawled_urls", [])
                for tech in url.get("technologies", [])
            )),
            "total_risk_factors": sum(
                len(url.get("security_findings", {}).get("risk_factors", []))
                for url in results.get("crawled_urls", [])
            )
        },
        "high_risk_findings": high_risk_urls,
        "technology_fingerprint": results.get("technology_summary", {}),
        "vulnerability_summary": results.get("vulnerability_summary", {}),
        "threat_intelligence": results.get("threat_intelligence", {})
    }


async def run_security_crawl(job_id: str, crawl_request: CrawlRequest, security_request: SecurityCrawlRequest):
    """Background task for security-focused crawling"""
    
    try:
        security_jobs[job_id]["status"] = "running"
        
        # Initialize security analyzers
        security_analyzer = SecurityAnalyzer()
        threat_collector = ThreatIntelligenceCollector()
        
        # Run the crawl
        crawler = WebCrawler()
        crawl_result = await crawler.crawl(crawl_request)
        
        # Perform security analysis on each URL
        security_results = []
        technology_summary = {}
        vulnerability_summary = {"total_vulns": 0, "endpoints": [], "risk_factors": []}
        threat_intel_summary = {"total_iocs": 0, "threat_levels": {"HIGH": 0, "MEDIUM": 0, "LOW": 0}}
        
        for url_data in crawl_result.crawled_urls:
            try:
                # Get the response again for security analysis (in production, cache this)
                import requests
                response = requests.get(url_data.url, timeout=10, verify=False)
                content = response.content
                content_str = content.decode('utf-8', errors='ignore')
                
                # Security analysis
                if security_request.enable_vulnerability_scan:
                    security_findings = security_analyzer.analyze_url(url_data.url, response, content)
                    url_data.security_findings = security_findings.__dict__
                    url_data.risk_score = security_findings.risk_score
                    
                    # Update summaries
                    vulnerability_summary["total_vulns"] += len(security_findings.exposed_endpoints)
                    vulnerability_summary["endpoints"].extend(security_findings.exposed_endpoints)
                    vulnerability_summary["risk_factors"].extend(security_findings.risk_factors)
                
                # Technology detection
                if security_request.enable_technology_detection:
                    for tech in security_findings.technologies:
                        technology_summary[tech] = technology_summary.get(tech, 0) + 1
                    url_data.technologies = security_findings.technologies
                
                # Threat intelligence
                if security_request.enable_threat_intelligence:
                    iocs = threat_collector.extract_iocs(content_str)
                    threat_assessment = threat_collector.assess_threat_level(content_str, url_data.url)
                    
                    url_data.threat_intelligence = {
                        "iocs": iocs,
                        "threat_assessment": threat_assessment
                    }
                    
                    # Update threat intel summary
                    threat_intel_summary["total_iocs"] += sum(len(ioc_list) for ioc_list in iocs.values())
                    threat_level = threat_assessment["threat_level"]
                    threat_intel_summary["threat_levels"][threat_level] += 1
                
                security_results.append(url_data.__dict__)
                
            except Exception as e:
                # Continue with other URLs even if one fails
                continue
        
        # Store results
        security_jobs[job_id]["status"] = "completed"
        security_jobs[job_id]["results"] = {
            "crawled_urls": security_results,
            "technology_summary": technology_summary,
            "vulnerability_summary": vulnerability_summary,
            "threat_intelligence": threat_intel_summary,
            "statistics": crawl_result.statistics.__dict__
        }
        
    except Exception as e:
        security_jobs[job_id]["status"] = "failed"
        security_jobs[job_id]["error"] = str(e)