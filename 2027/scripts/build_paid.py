"""Metabase 가입고객 리스트 + 해지 리스트(CSV) + 콘솔 GA4 → 유료 전환 합계(data/paid.json).

사용: python build_paid.py <가입고객_리스트.csv> [출력 경로] [해지_리스트.csv]
- 해지: 해지를 신청한 달 기준 고객 수. '유료전환 여부' 열이 있으면 유료 고객이었던 행만 센다. 파일이 없으면 해지·순증은 비워 둔다.
- 누적 유료 = paid_baseline(paid_baseline_date 기준) + 그 뒤 유료 전환 − 그 뒤 해지.
- 원본 CSV와 account_id 등 개인 정보는 저장하지 않는다. 출력은 월별·채널별·가입 수단별·요금제별 '합계 숫자'뿐.
- cohort = 가입한 달 기준(그 달 가입자가 지금까지 한 행동·결제, 그 달 가입자 전체의 현재 요금제·가입 수단·커머스 플랫폼) → 유료 전환 탭, 개요 흐름 차트.
- months = 결제·해지한 달 기준 합계 → 개요 월별 추이와 누적 카드.
- 채널: 콘솔 GA4 사용자 속성 acq_first_channel/acq_first_campaign을 account_id로 맞춘다.
  꼬리표는 console_attribution_since(2026-12-10)부터라 그 전 가입자는 대부분 '기타'(경로 모름).
- 가입 수단: 콘솔 GA4 auth_complete(auth_type=signup)의 method. 없으면 '미확인'.
- 필요 환경변수: GA4_CREDENTIALS (fetch_ga4.py와 같음)
"""
import csv
import json
import os
import re
import sys
from collections import defaultdict
from datetime import datetime, timedelta, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
sys.path.insert(0, HERE)
import fetch_ga4 as F  # noqa: E402
from channels import load_rules, classify  # noqa: E402

# 콘솔 GA4에서 세는 중간 단계 (튜토리얼 제외): 출력 이름 → 이벤트
STEP_EVENTS = {'upload': 'video_upload', 'copy': 'player_code_copy', 'card': 'payment_method_add'}
# 해지 기준은 '해지를 신청한 날'. 신청일 열이 있으면 그 열을 먼저 쓴다
CHURN_DATE = ['해지 신청일', '해지신청일', '해지 신청일자', '해지신청일자', '해지 신청일시', '해지신청일시', '해지일', '해지일자', '해지 일자', '해지일시', '해지 일시', '구독 해지일', '구독해지일', '유료 해지일', '유료해지일']
PLANS = ['Lite', 'Basic', 'Standard', 'Enterprise']


def nd(v):  # '2026/12/09, 4:12 오후' · '2026-12-09' → '2026-12-09'
    m = re.match(r'\s*(\d{4})[/.-](\d{1,2})[/.-](\d{1,2})', v or '')
    return f'{m[1]}-{int(m[2]):02d}-{int(m[3]):02d}' if m else ''


def col(row, *names):
    for n in names:
        if n in row:
            return (row[n] or '').strip()
    return ''


def plan_group(name):
    low = (name or '').lower()
    for p in PLANS:
        if p.lower() in low:
            return p
    return '무료 체험' if 'promotion' in low else '기타'  # 결제 전에는 플랜명이 Promotion


def read_churn(path, start):
    """해지 리스트 → 해지일 목록 (start 이후, 같은 고객의 같은 날짜는 한 번만)"""
    rd = csv.DictReader(open(path, encoding='utf-8-sig'))
    heads = rd.fieldnames or []
    dcol = next((h for h in CHURN_DATE if h in heads), None)
    icol = next((h for h in ('id', 'account_id') if h in heads), None)
    if not dcol or not icol:
        sys.exit('해지 리스트에서 고객 번호(id)나 해지일 열을 찾지 못했어요. 파일의 열 이름: ' + ', '.join(heads))
    seen = set()
    for r in rd:
        aid, d = (r[icol] or '').strip().replace(',', ''), nd(r[dcol])
        if '유료전환 여부' in heads and col(r, '유료전환 여부').upper() not in ('Y', 'YES', 'TRUE', '1'):
            continue
        if aid and d >= start:
            seen.add((aid, d))
    return sorted(d for _, d in seen)


def main():
    src = sys.argv[1]
    out = sys.argv[2] if len(sys.argv) > 2 else os.path.join(ROOT, 'data', 'paid.json')
    cfg = json.load(open(os.path.join(ROOT, 'config', 'dashboard.json'), encoding='utf-8'))
    start, since = cfg['start_date'], cfg['console_attribution_since']
    base = cfg['paid_baseline_date']
    # 누적 계산에는 기준일(base) 뒤의 해지가 모두 필요하므로, 대시보드 시작일이 더 늦어도 base부터 읽는다
    churn = read_churn(sys.argv[3], min(start, base)) if len(sys.argv) > 3 else None
    today = (datetime.now(timezone.utc) + timedelta(hours=9)).date()
    end = (today - timedelta(days=1)).isoformat()

    rows = []
    for r in csv.DictReader(open(src, encoding='utf-8-sig')):
        aid = col(r, 'id', 'account_id').replace(',', '')
        su = nd(col(r, '가입일'))
        if not aid or not su:
            continue
        paid_yn = col(r, '유료전환 여부').upper() in ('Y', 'YES', 'TRUE', '1')
        rows.append(dict(id=aid, signup=su, plan=col(r, '플랜명'), platform=col(r, '커머스 플랫폼').lower() or 'unknown',
                         paid=paid_yn, paid_date=nd(col(r, '유료전환일')) if paid_yn else ''))
    if not rows:
        sys.exit('리스트에서 읽은 행이 없어요. 열 이름(id, 가입일, 유료전환 여부 …)을 확인하세요.')

    rules = load_rules()
    client = F.make_client()
    prop = cfg['ga4_console_property']
    acq = {}
    for aid, ch, camp, _ in F.report(client, prop, since, end, ['customUser:account_id', 'customUser:acq_first_channel', 'customUser:acq_first_campaign']):
        if aid not in ('', '(not set)') and ch not in ('', '(not set)'):
            acq[aid] = (ch, camp)
    meth = {}
    flt = F.f_and(F.f_eq('eventName', 'auth_complete'), F.f_eq('customEvent:auth_type', 'signup'))
    for aid, m, _ in F.report(client, prop, start, end, ['customUser:account_id', 'customEvent:method'], flt=flt):
        if aid not in ('', '(not set)') and m not in ('', '(not set)'):
            meth[aid] = m

    # 카페24 앱·콘솔에서 바로 가입한 계정: 카페24 계정으로 가입했고 홈페이지 가입 버튼을 누른 기록이 없음
    c24 = {aid for aid, _ in F.report(client, prop, since, end, ['customUser:account_id'], flt=F.f_and(
        flt, F.f_eq('customEvent:method', 'cafe24'), F.f_eq('customUser:acq_entry_cta', '(none)')))} if rules['cafe24_signup_move']['enabled'] else set()

    done = {k: set() for k in STEP_EVENTS}  # 단계 → 그 행동을 한 account_id
    key_of = {e: k for k, e in STEP_EVENTS.items()}
    for ev, tut, aid, _ in F.report(client, prop, start, end, ['eventName', 'customEvent:is_tutorial', 'customUser:account_id'],
                                    flt=F.f_in('eventName', list(key_of))):
        if tut != 'true':
            done[key_of[ev]].add(aid)

    def channel(r):
        """첫 유입 경로가 우선이고, 경로를 모르면 기타. 커머스 플랫폼은 보지 않는다.
        카페24 앱에서 바로 가입한 사람은 channels()에서 카페24를 더한다."""
        ch, camp = acq.get(r['id'], ('', ''))
        cid = 'etc'
        if ' / ' in ch:
            s, m = ch.split(' / ', 1)
            cid = classify(dict(group='', source=s, medium=m, campaign=camp), rules)
        return cid

    def channels(r):
        """이 고객을 셀 채널 목록. 카페24 앱 가입은 카페24로 세고, keep_from=true면 Direct에도 그대로 둔다(양쪽에 셈)."""
        cid = channel(r)
        if r['id'] not in c24 or not (cid == 'direct' or r['id'] not in acq):
            return [cid]
        return ['cafe24', cid] if rules['cafe24_signup_move'].get('keep_from') and cid == 'direct' else ['cafe24']

    # channel: 단계 → 채널 → 고객 수 (그 달 가입자가 지금까지 한 행동). signup·paid·steps = 실제 전체 인원
    cohort = defaultdict(lambda: {'signup': 0, 'paid': 0, 'steps': {k: 0 for k in STEP_EVENTS}, 'channel': {k: defaultdict(int) for k in ('signup', *STEP_EVENTS, 'paid')},
                                  'plan': defaultdict(int), 'method': defaultdict(int), 'platform': defaultdict(int)})
    months = defaultdict(lambda: {'paid': 0, 'churn': None if churn is None else 0})
    for r in rows:
        if r['signup'] >= start:
            c = cohort[r['signup'][:7]]
            c['signup'] += 1
            c['paid'] += r['paid']
            for k in STEP_EVENTS:
                c['steps'][k] += r['id'] in done[k]
            for ch in channels(r):
                c['channel']['signup'][ch] += 1
                for k in STEP_EVENTS:
                    c['channel'][k][ch] += r['id'] in done[k]
                c['channel']['paid'][ch] += r['paid']
            c['plan'][plan_group(r['plan'])] += 1
            c['method'][meth.get(r['id'], 'unknown')] += 1
            c['platform'][r['platform']] += 1
        if r['paid'] and r['paid_date'] >= start:
            months[r['paid_date'][:7]]['paid'] += 1
    for d in churn or []:
        if d >= start:
            months[d[:7]]['churn'] += 1
    after = sum(r['paid'] and r['paid_date'] > base for r in rows)

    data = {
        'updated': (datetime.now(timezone.utc) + timedelta(hours=9)).strftime('%Y-%m-%d %H:%M'),
        'source': {'rows': len(rows), 'signup_from': min(r['signup'] for r in rows), 'signup_to': max(r['signup'] for r in rows)},
        'cum_paid': None if churn is None else cfg['paid_baseline'] + after - sum(d > base for d in churn),  # 해지 파일이 있어야 계산
        'months': months,
        'cohort': cohort,
    }
    os.makedirs(os.path.dirname(out), exist_ok=True)
    with open(out, 'w', encoding='utf-8') as f:
        json.dump(data, f, ensure_ascii=False, indent=1, sort_keys=True)
    print(f"완료: 리스트 {len(rows)}행 · {start} 이후 유료 전환 {sum(m['paid'] for m in months.values())}건 · "
          + (f"해지 {sum(d >= start for d in churn)}건 · 누적 유료 {data['cum_paid']}건" if churn is not None else '해지 파일 없음') + f' → {out}')


if __name__ == '__main__':
    main()
