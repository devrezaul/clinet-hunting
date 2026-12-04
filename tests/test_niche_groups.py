from client_hunting.utils import load_niche_groups, load_niches


def test_load_niche_groups_structure():
    groups = load_niche_groups()
    assert isinstance(groups, list)
    assert len(groups) == 10
    ids = [g["id"] for g in groups]
    assert len(ids) == len(set(ids))
    niches = load_niches()
    assert len(niches) == 95
    assert len(niches) == len(set(n.lower() for n in niches))
    flat = [n for g in groups for n in g["niches"]]
    assert flat == niches
