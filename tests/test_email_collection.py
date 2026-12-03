import pytest
from bs4 import BeautifulSoup

from client_hunting.store_analyzer import StoreAnalyzer, rank_emails
from client_hunting.orchestrator import ClientHuntingOrchestrator


def test_store_analyzer_collects_plain_text_generic_business_email():
    html = "<html><body>Contact: info@margaretspetstore.com</body></html>"
    soup = BeautifulSoup(html, "lxml")
    emails = StoreAnalyzer._extract_emails_from_html(html, soup)
    assert "info@margaretspetstore.com" in {e.lower() for e in emails}


def test_store_analyzer_collects_mailto_generic_business_email():
    html = '<html><body><a href="mailto:support@purepathshop.ca">Email us</a></body></html>'
    soup = BeautifulSoup(html, "lxml")
    emails = StoreAnalyzer._extract_emails_from_html(html, soup)
    assert "support@purepathshop.ca" in {e.lower() for e in emails}


def test_rank_emails_prefers_named_over_generic_same_domain():
    ranked = rank_emails(
        ["info@margaretspetstore.com", "owner@margaretspetstore.com"],
        "margaretspetstore.com",
    )
    assert ranked["primary_email"] == "owner@margaretspetstore.com"
    assert ranked["all_emails_ranked"] == [
        "owner@margaretspetstore.com",
        "info@margaretspetstore.com",
    ]


def test_rank_emails_keeps_generic_when_only_email():
    ranked = rank_emails(["info@margaretspetstore.com"], "margaretspetstore.com")
    assert ranked["primary_email"] == "info@margaretspetstore.com"
    assert ranked["ranking"] == "same_domain"


def test_fb_page_extraction_collects_generic_business_email():
    emails = ClientHuntingOrchestrator._extract_fb_page_emails(
        "Reach us at info@margaretspetstore.com for help"
    )
    assert "info@margaretspetstore.com" in {e.lower() for e in emails}


def test_hard_skip_localparts_still_filtered():
    html = "<html><body>noreply@example-store.com noreply@margaretspetstore.com</body></html>"
    soup = BeautifulSoup(html, "lxml")
    emails = StoreAnalyzer._extract_emails_from_html(html, soup)
    lowered = {e.lower() for e in emails}
    assert "noreply@margaretspetstore.com" not in lowered
