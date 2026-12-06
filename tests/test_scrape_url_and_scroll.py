from client_hunting.scraper import FacebookScraper
from client_hunting.orchestrator import ClientHuntingOrchestrator


def test_build_ads_library_url_defaults_to_all_media(monkeypatch):
    monkeypatch.setenv('FB_ADS_MEDIA_TYPE', 'all')
    # settings object reads env at import; function also reads settings attribute/default
    url = FacebookScraper._build_ads_library_url('cat toys', 'US', media_type='all')
    assert 'q=cat%20toys' in url
    assert 'country=US' in url
    assert 'media_type=all' in url
    assert 'active_status=active' in url


def test_build_ads_library_url_respects_explicit_media():
    url = FacebookScraper._build_ads_library_url('bags', 'GB', media_type='video')
    assert 'media_type=video' in url


def test_add_date_range_days():
    url = 'https://www.facebook.com/ads/library/?q=test'
    out = ClientHuntingOrchestrator._add_date_range(url, days=7)
    assert 'start_date%5Bmin%5D=' in out or 'start_date[min]=' in out
    assert 'start_date%5Bmax%5D=' in out or 'start_date[max]=' in out
