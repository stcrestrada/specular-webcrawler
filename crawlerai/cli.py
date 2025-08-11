#!/usr/bin/env python3
"""
CrawlerAI CLI - Command line interface for testing the web crawler
"""

import asyncio
import json
import sys
import time
from typing import List, Optional

import click
import requests
from rich.console import Console
from rich.table import Table
from rich.progress import Progress, SpinnerColumn, TextColumn
from rich.panel import Panel
from rich.json import JSON

from .models import CrawlRequest
from .crawler import WebCrawler

console = Console()


@click.group()
@click.version_option(version='0.1.0')
def main():
    """CrawlerAI - High-performance web crawler CLI"""
    pass


@main.command()
@click.argument('url')
@click.option('--depth', '-d', default=2, help='Maximum crawl depth')
@click.option('--domains', '-dm', multiple=True, help='Allowed domains (can specify multiple)')
@click.option('--blacklist', '-b', multiple=True, help='Blacklisted file extensions')
@click.option('--sync', is_flag=True, help='Use synchronous crawler (no async)')
@click.option('--output', '-o', help='Output file for results (JSON format)')
@click.option('--verbose', '-v', is_flag=True, help='Verbose output')
def crawl(
    url: str,
    depth: int,
    domains: tuple,
    blacklist: tuple,
    sync: bool,
    output: Optional[str],
    verbose: bool
):
    """Crawl a website directly (without API server)"""
    
    console.print(Panel.fit(
        f"[bold blue]CrawlerAI Direct Crawl[/bold blue]\n"
        f"URL: {url}\n"
        f"Max Depth: {depth}\n"
        f"Mode: {'Synchronous' if sync else 'Asynchronous'}",
        border_style="blue"
    ))
    
    # Create crawl request
    request = CrawlRequest(
        start_url=url,
        max_depth=depth,
        allowed_domains=list(domains) if domains else [],
        blacklisted_extensions=list(blacklist) if blacklist else []
    )
    
    if verbose:
        console.print(f"[yellow]Request details:[/yellow]")
        console.print(JSON(json.dumps(request.__dict__, indent=2)))
    
    # Execute crawl
    try:
        with Progress(
            SpinnerColumn(),
            TextColumn("[progress.description]{task.description}"),
            console=console
        ) as progress:
            task = progress.add_task("Crawling...", total=None)
            
            if sync:
                from .crawler import SyncWebCrawler
                crawler = SyncWebCrawler()
                result = asyncio.run(crawler.crawl(request))
            else:
                crawler = WebCrawler()
                result = asyncio.run(crawler.crawl(request))
            
            progress.update(task, completed=True, description="✅ Crawl completed!")
        
        # Display results
        display_results(result, verbose)
        
        # Save to file if requested
        if output:
            with open(output, 'w') as f:
                json.dump(result.to_dict(), f, indent=2)
            console.print(f"[green]Results saved to {output}[/green]")
            
    except Exception as e:
        console.print(f"[red]Error during crawl: {str(e)}[/red]")
        sys.exit(1)


@main.command()
@click.argument('url')
@click.option('--depth', '-d', default=2, help='Maximum crawl depth')
@click.option('--domains', '-dm', multiple=True, help='Allowed domains')
@click.option('--blacklist', '-b', multiple=True, help='Blacklisted extensions')
@click.option('--api-url', default='http://localhost:8000', help='API server URL')
@click.option('--wait', '-w', is_flag=True, help='Wait for completion and show results')
def api_crawl(
    url: str,
    depth: int,
    domains: tuple,
    blacklist: tuple,
    api_url: str,
    wait: bool
):
    """Submit crawl job to API server"""
    
    console.print(Panel.fit(
        f"[bold green]CrawlerAI API Crawl[/bold green]\n"
        f"URL: {url}\n"
        f"API: {api_url}\n"
        f"Max Depth: {depth}",
        border_style="green"
    ))
    
    # Prepare request (using simplified distributed API)
    payload = {
        "start_url": url,
        "max_depth": depth,
        "allowed_domains": list(domains),
        "blacklisted_extensions": list(blacklist) if blacklist else []
    }
    
    try:
        # Submit job
        response = requests.post(f"{api_url}/crawl", json=payload, timeout=30)
        response.raise_for_status()
        
        job_data = response.json()
        job_id = job_data["job_id"]
        
        console.print(f"[green]✅ Job submitted successfully![/green]")
        console.print(f"Job ID: [bold]{job_id}[/bold]")
        console.print(f"Status: {job_data['status']}")
        
        if wait:
            wait_for_completion(api_url, job_id)
        else:
            console.print(f"\nCheck status with: [bold]crawlerai status {job_id} --api-url {api_url}[/bold]")
            console.print(f"Get results with: [bold]crawlerai results {job_id} --api-url {api_url}[/bold]")
            
    except requests.exceptions.RequestException as e:
        console.print(f"[red]API request failed: {str(e)}[/red]")
        console.print(f"[yellow]Is the API server running at {api_url}?[/yellow]")
        sys.exit(1)


@main.command()
@click.argument('job_id')
@click.option('--api-url', default='http://localhost:8000', help='API server URL')
def status(job_id: str, api_url: str):
    """Check the status of a crawl job"""
    
    try:
        response = requests.get(f"{api_url}/status/{job_id}", timeout=10)
        response.raise_for_status()
        
        status_data = response.json()
        
        console.print(Panel.fit(
            f"[bold blue]Job Status[/bold blue]\n"
            f"Job ID: {job_id}\n"
            f"Status: {status_data['status']}\n" +
            (f"Progress: {status_data.get('progress', 'N/A')}\n" if status_data.get('progress') else "") +
            (f"Error: {status_data['error']}" if status_data.get('error') else ""),
            border_style="blue"
        ))
        
    except requests.exceptions.RequestException as e:
        console.print(f"[red]Failed to get status: {str(e)}[/red]")
        sys.exit(1)


@main.command()
@click.argument('job_id')
@click.option('--api-url', default='http://localhost:8000', help='API server URL')
@click.option('--output', '-o', help='Save results to file')
@click.option('--verbose', '-v', is_flag=True, help='Show detailed results')
def results(job_id: str, api_url: str, output: Optional[str], verbose: bool):
    """Get the results of a completed crawl job"""
    
    try:
        response = requests.get(f"{api_url}/results/{job_id}", timeout=10)
        response.raise_for_status()
        
        result_data = response.json()
        
        # Display results
        display_api_results(result_data, verbose)
        
        # Save to file if requested
        if output:
            with open(output, 'w') as f:
                json.dump(result_data, f, indent=2)
            console.print(f"[green]Results saved to {output}[/green]")
            
    except requests.exceptions.HTTPError as e:
        if e.response.status_code == 202:
            console.print("[yellow]Job is still in progress. Please try again later.[/yellow]")
        elif e.response.status_code == 404:
            console.print("[red]Job not found.[/red]")
        else:
            console.print(f"[red]Failed to get results: {str(e)}[/red]")
        sys.exit(1)
    except requests.exceptions.RequestException as e:
        console.print(f"[red]Request failed: {str(e)}[/red]")
        sys.exit(1)


@main.command()
@click.option('--api-url', default='http://localhost:8000', help='API server URL')
def jobs(api_url: str):
    """List all crawl jobs"""
    
    try:
        response = requests.get(f"{api_url}/jobs", timeout=10)
        response.raise_for_status()
        
        jobs_data = response.json()
        
        if not jobs_data.get('jobs'):
            console.print("[yellow]No jobs found.[/yellow]")
            return
        
        table = Table(title="Crawl Jobs")
        table.add_column("Job ID", style="cyan")
        table.add_column("Status", style="magenta")
        table.add_column("Start URL", style="green")
        
        for job in jobs_data['jobs']:
            table.add_row(
                job['job_id'],
                job['status'],
                job['start_url']
            )
        
        console.print(table)
        
    except requests.exceptions.RequestException as e:
        console.print(f"[red]Failed to list jobs: {str(e)}[/red]")
        sys.exit(1)


def wait_for_completion(api_url: str, job_id: str):
    """Wait for job completion and show progress"""
    
    with Progress(
        SpinnerColumn(),
        TextColumn("[progress.description]{task.description}"),
        console=console
    ) as progress:
        task = progress.add_task("Waiting for completion...", total=None)
        
        while True:
            try:
                response = requests.get(f"{api_url}/status/{job_id}", timeout=10)
                response.raise_for_status()
                
                status_data = response.json()
                status = status_data['status']
                
                if status in ['SUCCESS', 'FAILURE', 'completed', 'failed']:
                    progress.update(task, completed=True, 
                                  description="✅ Job completed!" if status in ['SUCCESS', 'completed'] 
                                  else "❌ Job failed!")
                    break
                
                # Update progress description
                if status_data.get('progress'):
                    progress_info = status_data['progress']
                    if isinstance(progress_info, dict) and 'status' in progress_info:
                        progress.update(task, description=f"⏳ {progress_info['status']}")
                
                time.sleep(2)  # Wait 2 seconds before checking again
                
            except Exception as e:
                progress.update(task, completed=True, description=f"❌ Error: {str(e)}")
                break
    
    # Get and display final results
    if status in ['SUCCESS', 'completed']:
        console.print("[green]Getting results...[/green]")
        try:
            response = requests.get(f"{api_url}/results/{job_id}", timeout=10)
            response.raise_for_status()
            result_data = response.json()
            display_api_results(result_data, verbose=True)
        except Exception as e:
            console.print(f"[red]Failed to get results: {str(e)}[/red]")


def display_results(result, verbose: bool = False):
    """Display crawl results in a formatted way"""
    
    stats = result.statistics
    
    # Summary panel
    console.print(Panel.fit(
        f"[bold green]Crawl Results Summary[/bold green]\n"
        f"URLs Crawled: {stats.total_urls_crawled}\n"
        f"Errors: {stats.total_errors}\n"
        f"Success Rate: {((stats.total_urls_crawled - stats.total_errors) / max(stats.total_urls_crawled, 1) * 100):.1f}%",
        border_style="green"
    ))
    
    # Status code statistics
    if stats.status_code_stats:
        table = Table(title="Status Code Statistics")
        table.add_column("Status Code", style="cyan")
        table.add_column("Count", style="magenta")
        
        for code, count in sorted(stats.status_code_stats.items()):
            table.add_row(str(code), str(count))
        
        console.print(table)
    
    # Domain statistics
    if stats.domain_stats:
        table = Table(title="Domain Statistics")
        table.add_column("Domain", style="cyan")
        table.add_column("URLs", style="magenta")
        
        for domain, count in sorted(stats.domain_stats.items(), key=lambda x: x[1], reverse=True):
            table.add_row(domain, str(count))
        
        console.print(table)
    
    # Detailed URL list (if verbose)
    if verbose and result.crawled_urls:
        console.print("\n[bold yellow]Detailed URL List:[/bold yellow]")
        url_table = Table()
        url_table.add_column("URL", style="blue")
        url_table.add_column("Status", style="green")
        url_table.add_column("Size", style="cyan")
        url_table.add_column("Title", style="magenta")
        
        for url_data in result.crawled_urls[:50]:  # Limit to first 50 URLs
            title = url_data.content_title[:50] + "..." if url_data.content_title and len(url_data.content_title) > 50 else url_data.content_title or "N/A"
            url_table.add_row(
                url_data.url[:80] + "..." if len(url_data.url) > 80 else url_data.url,
                str(url_data.status_code),
                f"{url_data.content_size:,} bytes",
                title
            )
        
        console.print(url_table)
        
        if len(result.crawled_urls) > 50:
            console.print(f"[yellow]... and {len(result.crawled_urls) - 50} more URLs[/yellow]")


def display_api_results(result_data: dict, verbose: bool = False):
    """Display API results in a formatted way"""
    
    stats = result_data.get('statistics', {})
    
    # Summary
    console.print(Panel.fit(
        f"[bold green]API Crawl Results[/bold green]\n"
        f"URLs Crawled: {stats.get('total_urls_crawled', 0)}\n"
        f"Errors: {stats.get('total_errors', 0)}\n"
        f"Domains: {len(stats.get('domain_stats', {}))}\n"
        f"Status Codes: {len(stats.get('status_code_stats', {}))}",
        border_style="green"
    ))
    
    if verbose:
        console.print(JSON(json.dumps(result_data, indent=2)))


if __name__ == '__main__':
    main()