"""channel_rules.json을 읽어 GA4 첫 사용자 행을 채널로 분류한다."""
import json
import os

RULES_PATH = os.path.join(os.path.dirname(__file__), '..', 'config', 'channel_rules.json')


def load_rules(path=RULES_PATH):
    with open(path, encoding='utf-8') as f:
        return json.load(f)


def _low(v):
    return (v or '').strip().lower()


def _match(cond, row):
    """cond의 모든 항목이 맞아야 True (항목 안의 값들은 하나만 맞으면 됨)."""
    src, med, camp, grp = _low(row['source']), _low(row['medium']), _low(row['campaign']), _low(row['group'])
    checks = {
        'source':            lambda vals: src in vals,
        'source_contains':   lambda vals: any(v in src for v in vals),
        'medium':            lambda vals: med in vals,
        'source_medium':     lambda vals: f'{src} / {med}' in vals,
        'campaign_contains': lambda vals: any(v in camp for v in vals),
        'channel_group':     lambda vals: grp in vals,
    }
    keys = [k for k in cond if k in checks]
    if not keys:
        return False
    return all(checks[k]([_low(v) for v in cond[k]]) for k in keys)


def classify(row, rules):
    """row: {'group','source','medium','campaign'} → 채널 id"""
    for ch in rules['channels']:
        if ch['id'] == 'etc':
            continue
        # rules 목록의 각 덩어리는 '또는', 한 덩어리 안의 조건들은 '그리고'
        conds = ch.get('rules')
        if conds is None:
            conds = [{k: ch[k] for k in ch if not k.startswith('_') and k not in ('id', 'name')}]
        if any(_match(c, row) for c in conds):
            return ch['id']
    return 'etc'
