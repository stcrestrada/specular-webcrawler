"""
Security-focused analysis for web crawling
Designed for cybersecurity threat intelligence gathering
"""

import re
import logging
from dataclasses import dataclass, field
from typing import List, Dict, Optional, Set
from urllib.parse import urlparse
import hashlib

logger = logging.getLogger(__name__)


@dataclass
class SecurityFindings:
    """Security analysis results for a crawled URL"""
    url: str
    
    # Technology fingerprinting
    technologies: List[str] = field(default_factory=list)
    server_headers: Dict[str, str] = field(default_factory=dict)
    
    # Security headers analysis
    security_headers: Dict[str, str] = field(default_factory=dict)
    missing_security_headers: List[str] = field(default_factory=list)
    
    # Vulnerability indicators
    exposed_endpoints: List[str] = field(default_factory=list)
    suspicious_patterns: List[str] = field(default_factory=list)
    
    # Certificate information
    ssl_info: Dict[str, str] = field(default_factory=dict)
    
    # Content analysis
    sensitive_data_patterns: List[str] = field(default_factory=list)
    external_resources: List[str] = field(default_factory=list)
    
    # Risk scoring
    risk_score: int = 0
    risk_factors: List[str] = field(default_factory=list)


class SecurityAnalyzer:
    """Analyzes crawled content for cybersecurity insights"""
    
    def __init__(self):
        self.vulnerability_patterns = [
            # Common vulnerable endpoints
            r'/admin(?:/|$)',
            r'/wp-admin(?:/|$)', 
            r'/phpmyadmin(?:/|$)',
            r'/dashboard(?:/|$)',
            r'/api/v[0-9]+(?:/|$)',
            r'/\.git(?:/|$)',
            r'/\.env(?:$)',
            r'/backup(?:/|$)',
            r'/config(?:/|$)',
            r'/test(?:/|$)',
            r'/debug(?:/|$)',
        ]
        
        self.sensitive_patterns = [
            # Potential data leaks
            r'(?i)(api[_-]?key|apikey)\s*[:=]\s*[\'"]?([a-zA-Z0-9]{16,})',
            r'(?i)(secret[_-]?key|secretkey)\s*[:=]\s*[\'"]?([a-zA-Z0-9]{16,})',
            r'(?i)(password|passwd)\s*[:=]\s*[\'"]?([^\s\'"]{6,})',
            r'(?i)(token)\s*[:=]\s*[\'"]?([a-zA-Z0-9]{20,})',
            r'(?i)(aws[_-]?access[_-]?key[_-]?id)\s*[:=]\s*[\'"]?([A-Z0-9]{20})',
            r'(?i)(private[_-]?key|privatekey)',
            r'\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Z|a-z]{2,}\b',  # Email addresses
        ]
        
        self.technology_signatures = {
            'WordPress': [r'wp-content', r'wp-includes', r'/wp-admin/'],
            'Drupal': [r'/sites/default/', r'drupal\.js'],
            'Joomla': [r'/components/com_', r'joomla'],
            'Apache': [r'Server:\s*Apache'],
            'Nginx': [r'Server:\s*nginx'],
            'IIS': [r'Server:\s*Microsoft-IIS'],
            'Express': [r'X-Powered-By:\s*Express'],
            'Django': [r'csrfmiddlewaretoken', r'Django'],
            'Flask': [r'Server:\s*Werkzeug'],
            'React': [r'react', r'__REACT_DEVTOOLS_GLOBAL_HOOK__'],
            'Vue': [r'vue\.js', r'Vue\.'],
            'Angular': [r'ng-version', r'angular'],
        }
        
        self.critical_security_headers = [
            'Content-Security-Policy',
            'X-Frame-Options', 
            'X-Content-Type-Options',
            'Strict-Transport-Security',
            'X-XSS-Protection',
            'Referrer-Policy'
        ]
    
    def analyze_url(self, url: str, response, content: bytes) -> SecurityFindings:
        """Perform comprehensive security analysis on crawled content"""
        findings = SecurityFindings(url=url)
        
        try:
            # Analyze headers
            self._analyze_headers(response, findings)
            
            # Analyze content
            content_str = content.decode('utf-8', errors='ignore')
            self._analyze_content(content_str, findings)
            
            # Check for exposed endpoints
            self._check_vulnerable_endpoints(url, findings)
            
            # Technology fingerprinting
            self._identify_technologies(response, content_str, findings)
            
            # Calculate risk score
            self._calculate_risk_score(findings)
            
        except Exception as e:
            logger.error(f"Security analysis failed for {url}: {str(e)}")
        
        return findings
    
    def _analyze_headers(self, response, findings: SecurityFindings):
        """Analyze HTTP headers for security indicators"""
        if not hasattr(response, 'headers'):
            return
            
        headers = dict(response.headers)
        findings.server_headers = headers
        
        # Check security headers
        for header in self.critical_security_headers:
            if header in headers:
                findings.security_headers[header] = headers[header]
            else:
                findings.missing_security_headers.append(header)
        
        # Analyze server information
        server = headers.get('Server', '')
        if server:
            findings.technologies.append(f"Server: {server}")
            
        # Check for information disclosure
        if 'X-Powered-By' in headers:
            findings.technologies.append(f"X-Powered-By: {headers['X-Powered-By']}")
            findings.risk_factors.append("Server technology disclosed in headers")
    
    def _analyze_content(self, content: str, findings: SecurityFindings):
        """Analyze page content for security issues"""
        
        # Check for sensitive data patterns
        for pattern in self.sensitive_patterns:
            matches = re.findall(pattern, content)
            if matches:
                pattern_name = pattern[:50] + "..." if len(pattern) > 50 else pattern
                findings.sensitive_data_patterns.append(f"Pattern: {pattern_name}")
                findings.risk_factors.append("Potential sensitive data exposure")
        
        # Find external resources
        external_urls = re.findall(r'https?://(?!(?:www\.)?{})[\w\.-]+\.\w+'.format(
            re.escape(urlparse(findings.url).netloc)), content)
        findings.external_resources = list(set(external_urls))
        
        # Check for common security misconfigurations
        if 'debug' in content.lower() and ('true' in content.lower() or 'enabled' in content.lower()):
            findings.risk_factors.append("Debug mode potentially enabled")
            
        if re.search(r'(?i)error|exception|stack\s*trace', content):
            findings.risk_factors.append("Error messages or stack traces exposed")
    
    def _check_vulnerable_endpoints(self, url: str, findings: SecurityFindings):
        """Check if URL matches known vulnerable endpoint patterns"""
        path = urlparse(url).path.lower()
        
        for pattern in self.vulnerability_patterns:
            if re.search(pattern, path):
                findings.exposed_endpoints.append(pattern)
                findings.risk_factors.append(f"Potentially vulnerable endpoint: {pattern}")
    
    def _identify_technologies(self, response, content: str, findings: SecurityFindings):
        """Identify technologies and frameworks in use"""
        
        # Check headers for technology indicators
        headers_str = str(dict(response.headers)) if hasattr(response, 'headers') else ""
        
        # Check content and headers for technology signatures
        combined_content = content + headers_str
        
        for tech, patterns in self.technology_signatures.items():
            for pattern in patterns:
                if re.search(pattern, combined_content, re.IGNORECASE):
                    if tech not in findings.technologies:
                        findings.technologies.append(tech)
                    break
    
    def _calculate_risk_score(self, findings: SecurityFindings):
        """Calculate overall risk score based on findings"""
        score = 0
        
        # Missing security headers
        score += len(findings.missing_security_headers) * 10
        
        # Exposed endpoints
        score += len(findings.exposed_endpoints) * 25
        
        # Sensitive data patterns
        score += len(findings.sensitive_data_patterns) * 30
        
        # General risk factors
        score += len(findings.risk_factors) * 15
        
        # Technology disclosure
        score += len([t for t in findings.technologies if 'Server:' in t or 'X-Powered-By:' in t]) * 5
        
        findings.risk_score = min(score, 100)  # Cap at 100


class ThreatIntelligenceCollector:
    """Specialized crawler for threat intelligence gathering"""
    
    def __init__(self):
        self.ioc_patterns = {
            'ip_addresses': r'\b(?:[0-9]{1,3}\.){3}[0-9]{1,3}\b',
            'domains': r'\b[a-zA-Z0-9]([a-zA-Z0-9\-]*[a-zA-Z0-9])?(\.[a-zA-Z0-9]([a-zA-Z0-9\-]*[a-zA-Z0-9])?)*\.(com|org|net|info|biz|co|io|ai|dev)\b',
            'file_hashes': r'\b[a-fA-F0-9]{32}\b|\b[a-fA-F0-9]{40}\b|\b[a-fA-F0-9]{64}\b',
            'bitcoin_addresses': r'\b[13][a-km-zA-HJ-NP-Z1-9]{25,34}\b',
            'email_addresses': r'\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Z|a-z]{2,}\b'
        }
        
        self.threat_keywords = [
            'malware', 'ransomware', 'phishing', 'botnet', 'exploit',
            'vulnerability', 'breach', 'leak', 'dump', 'hack', 'ddos',
            'trojan', 'backdoor', 'rootkit', 'keylogger', 'stealer'
        ]
    
    def extract_iocs(self, content: str) -> Dict[str, List[str]]:
        """Extract Indicators of Compromise from content"""
        iocs = {}
        
        for ioc_type, pattern in self.ioc_patterns.items():
            matches = list(set(re.findall(pattern, content, re.IGNORECASE)))
            if matches:
                iocs[ioc_type] = matches[:50]  # Limit results
        
        return iocs
    
    def assess_threat_level(self, content: str, url: str) -> Dict[str, any]:
        """Assess threat level based on content analysis"""
        threat_score = 0
        threat_indicators = []
        
        content_lower = content.lower()
        
        # Check for threat keywords
        for keyword in self.threat_keywords:
            if keyword in content_lower:
                threat_score += 10
                threat_indicators.append(f"Threat keyword: {keyword}")
        
        # Check for suspicious patterns
        if re.search(r'(?i)(sell|buy|purchase).*(dump|database|leak)', content):
            threat_score += 50
            threat_indicators.append("Potential data trading activity")
        
        if re.search(r'(?i)(crack|keygen|serial|license)', content):
            threat_score += 30
            threat_indicators.append("Potential software piracy content")
        
        # Domain reputation (basic heuristics)
        domain = urlparse(url).netloc
        if any(suspicious in domain for suspicious in ['temp', 'tmp', 'test', '000']):
            threat_score += 20
            threat_indicators.append("Suspicious domain name pattern")
        
        return {
            'threat_score': min(threat_score, 100),
            'threat_level': self._get_threat_level(threat_score),
            'indicators': threat_indicators
        }
    
    def _get_threat_level(self, score: int) -> str:
        """Convert numeric score to threat level"""
        if score >= 70:
            return "HIGH"
        elif score >= 40:
            return "MEDIUM" 
        elif score >= 20:
            return "LOW"
        else:
            return "MINIMAL"