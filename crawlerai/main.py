import logging
import uuid
from typing import Dict, List, Optional

from fastapi import FastAPI, HTTPException
from fastapi.responses import JSONResponse
from pydantic import BaseModel, HttpUrl

from .models import CrawlRequest
from .tasks import (
    start_distributed_crawl, get_distributed_crawl_status, get_distributed_crawl_results
)
from .security_api import router as security_router

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

app = FastAPI(
    title="CrawlerAI",
    description="High-performance async web crawler with cybersecurity intelligence capabilities",
    version="0.1.0",
    docs_url="/docs",
    redoc_url="/redoc"
)

# Include security intelligence router
app.include_router(security_router)

# In-memory storage for demo (use Redis/database in production)
crawl_jobs: Dict[str, dict] = {}


class CrawlRequestAPI(BaseModel):
    """API request model for distributed crawl operations"""
    start_url: HttpUrl
    max_depth: int = 2
    allowed_domains: List[str] = []
    blacklisted_extensions: List[str] = [
        '.jpg', '.jpeg', '.png', '.gif', '.css', '.js', '.ico', '.svg',
        '.pdf', '.zip', '.tar', '.gz', '.mp4', '.mp3', '.avi'
    ]

    class Config:
        json_schema_extra = {
            "example": {
                "start_url": "https://example.com",
                "max_depth": 2,
                "allowed_domains": ["example.com", "subdomain.example.com"],
                "blacklisted_extensions": [".jpg", ".css", ".js"]
            }
        }


class CrawlResponse(BaseModel):
    """API response model for crawl initiation"""
    job_id: str
    status: str
    message: str
    start_url: str


class StatusResponse(BaseModel):
    """API response model for job status"""
    job_id: str
    status: str
    progress: Optional[Dict] = None
    error: Optional[str] = None


@app.get("/")
async def root():
    """Root endpoint with API information"""
    return {
        "message": "CrawlerAI - High-performance web crawler with cybersecurity intelligence",
        "version": "0.1.0",
        "company": "Built for Specular - Cybersecurity Solutions",
        "capabilities": {
            "web_crawling": "High-performance distributed crawling",
            "security_analysis": "Vulnerability scanning and threat intelligence",
            "technology_detection": "Framework and service fingerprinting",
            "threat_intelligence": "IOC extraction and threat assessment"
        },
        "endpoints": {
            "basic_crawl": "POST /crawl",
            "security_scan": "POST /security/scan",
            "threat_intel": "POST /security/threat-intel", 
            "status": "GET /status/{job_id}",
            "results": "GET /results/{job_id}",
            "docs": "GET /docs"
        }
    }


@app.get("/health")
async def health_check():
    """Health check endpoint"""
    return {"status": "healthy", "service": "crawlerai"}


@app.post("/crawl", response_model=CrawlResponse)
async def start_crawl(request: CrawlRequestAPI):
    """Start a new distributed crawl job"""
    job_id = str(uuid.uuid4())
    
    # Convert API model to internal model
    crawl_request = CrawlRequest(
        start_url=str(request.start_url),
        max_depth=request.max_depth,
        allowed_domains=request.allowed_domains,
        blacklisted_extensions=request.blacklisted_extensions
    )
    
    try:
        # Use distributed crawling with Redis deduplication
        task = start_distributed_crawl.delay(crawl_request.__dict__, job_id)
        crawl_jobs[job_id] = {
            "celery_task_id": task.id,
            "status": "pending", 
            "request": crawl_request.__dict__,
            "distributed": True
        }
        
        logger.info(f"Started distributed crawl job {job_id} for {request.start_url}")
        
        return CrawlResponse(
            job_id=job_id,
            status="pending",
            message="Distributed crawl job started - workers will process URLs concurrently",
            start_url=str(request.start_url)
        )
        
    except Exception as e:
        logger.error(f"Failed to start crawl job: {str(e)}")
        raise HTTPException(status_code=500, detail=f"Failed to start crawl: {str(e)}")


@app.get("/status/{job_id}", response_model=StatusResponse)
async def get_crawl_status(job_id: str):
    """Get the status of a distributed crawl job"""
    if job_id not in crawl_jobs:
        raise HTTPException(status_code=404, detail="Job not found")
    
    # Get status from distributed crawl system
    status_info = get_distributed_crawl_status(job_id)
    
    if 'error' in status_info:
        return StatusResponse(
            job_id=job_id,
            status="error",
            error=status_info['error']
        )
    
    return StatusResponse(
        job_id=job_id,
        status=status_info["status"],
        progress=status_info.get("progress"),
        error=status_info.get("error")
    )


@app.get("/results/{job_id}")
async def get_crawl_results(job_id: str):
    """Get the results of a completed distributed crawl job"""
    if job_id not in crawl_jobs:
        raise HTTPException(status_code=404, detail="Job not found")
    
    # Get results from distributed crawl system
    results = get_distributed_crawl_results(job_id)
    
    if 'error' in results:
        if 'not found' in results['error'].lower():
            raise HTTPException(status_code=404, detail="Distributed crawl job not found")
        else:
            raise HTTPException(status_code=500, detail=results['error'])
    
    return results


@app.delete("/jobs/{job_id}")
async def cancel_crawl_job(job_id: str):
    """Cancel a running distributed crawl job"""
    if job_id not in crawl_jobs:
        raise HTTPException(status_code=404, detail="Job not found")
    
    job = crawl_jobs[job_id]
    
    # Revoke the initial Celery task (note: individual URL tasks may still complete)
    from .tasks import celery_app
    celery_app.control.revoke(job["celery_task_id"], terminate=True)
    
    # Update job status
    crawl_jobs[job_id]["status"] = "cancelled"
    
    return {"message": f"Distributed crawl job {job_id} cancelled (note: some URL tasks may still complete)"}


@app.get("/jobs")
async def list_crawl_jobs():
    """List all crawl jobs"""
    return {
        "jobs": [
            {
                "job_id": job_id,
                "status": job["status"],
                "start_url": job["request"]["start_url"]
            }
            for job_id, job in crawl_jobs.items()
        ]
    }




@app.exception_handler(Exception)
async def global_exception_handler(request, exc):
    """Global exception handler"""
    logger.error(f"Unhandled exception: {str(exc)}")
    return JSONResponse(
        status_code=500,
        content={"detail": "Internal server error"}
    )


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(
        "main:app",
        host="0.0.0.0",
        port=8000,
        reload=True,
        log_level="info"
    )