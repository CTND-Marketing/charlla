"""찰나 2027 대시보드: GA4(홈페이지·콘솔)에서 데이터를 가져와 2027/data/data.json을 만든다.

실행: python 2027/scripts/fetch_ga4.py
인증: 환경변수 GA4_CREDENTIALS (JSON 문자열). 마케터 계정 허가증(authorized_user) 또는 서비스 계정 키 둘 다 가능.
기간: config/dashboard.json의 start_date ~ 어제(한국 시간).
"""
import csv
import json
import os
import sys
from collections import defaultdict
from datetime import date, datetime, timedelta, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)  # 2027/
sys.path.insert(0, HERE)
from channels import load_rules, classify  # noqa: E402

from google.analytics.data_v1beta import BetaAnalyticsDataClient  # noqa: E402
from google.analytics.data_v1beta.types import (  # noqa: E402
    DateRange, Dimension, Filter, FilterExpression, FilterExpressionList, Metric, RunReportRequest)

KST = timezone(timedelta(hours=9))
DEVICE_NAMES = {'desktop': 'pc', 'mobile': 'mobile', 'tablet': 'tablet'}
_CREDS = None  # 유입경로(퍼널) 보고서용으로 같은 인증 재사용


# ---------- GA4 공통 ----------
def make_client():
    raw = os.environ.get('GA4_CREDENTIALS')
    if not raw:
        sys.exit('GA4_CREDENTIALS 환경변수가 없습니다.')
    info = json.loads(raw)
    if info.get('type') == 'authorized_user':
        from google.oauth2.credentials import Credentials
        creds = Credentials.from_authorized_user_info(info, ['https://www.googleapis.com/auth/analytics.readonly'])
    else:
        from google.oauth2 import service_account
        creds = service_account.Credentials.from_service_account_info(
            info, scopes=['https://www.googleapis.com/auth/analytics.readonly'])
    global _CREDS
    _CREDS = creds
    return BetaAnalyticsDataClient(credentials=creds)


def f_eq(field, value):
    return FilterExpression(filter=Filter(field_name=field, string_filter=Filter.StringFilter(value=value)))


def f_in(field, values):
    return FilterExpression(filter=Filter(field_name=field, in_list_filter=Filter.InListFilter(values=values)))


def f_and(*exprs):
    return FilterExpression(and_group=FilterExpressionList(expressions=list(exprs)))


def report(client, prop, start, end, dims, metric='totalUsers', flt=None):
    """행 목록 [(차원값..., 숫자...)]을 돌려준다. 1만 행 단위로 끝까지 읽는다. metric은 이름 하나 또는 목록."""
    metrics = [metric] if isinstance(metric, str) else list(metric)
    rows, offset = [], 0
    while True:
        req = RunReportRequest(property=f'properties/{prop}', date_ranges=[DateRange(start_date=start, end_date=end)],
                               dimensions=[Dimension(name=d) for d in dims], metrics=[Metric(name=x) for x in metrics],
                               limit=10000, offset=offset)
        if flt is not None:
            req.dimension_filter = flt
        res = client.run_report(req)
        for r in res.rows:
            rows.append([v.value for v in r.dimension_values] + [int(float(v.value)) for v in r.metric_values])
        offset += len(res.rows)
        if not res.rows or offset >= res.row_count:
            return rows


def month_ranges(start, end):
    """'2026-12-01'~'2027-02-10' → [('2026-12-01','2026-12-31'), ('2027-01-01','2027-01-31'), ('2027-02-01','2027-02-10')]"""
    out, d, last = [], date.fromisoformat(start), date.fromisoformat(end)
    while d <= last:
        nxt = (d.replace(day=28) + timedelta(days=4)).replace(day=1)
        out.append((d.isoformat(), min(nxt - timedelta(days=1), last).isoformat()))
        d = nxt
    return out


def cafe24_funnel(prop, start, end, mv):
    """카페24 앱 가입 시도·완료 수: GA4 탐색 '회원가입 유입경로'와 같은 방식.

    signup_entry 값(cafe24_app)으로 '계정 만들기'를 시작한 사람(시도)과 '가입 완료'까지 간 사람(완료)을
    월별·기기별로 센다. 탐색 보고서처럼 signup_entry는 첫 단계에서만 본다(가입 완료에는 값이 비는 경우가 있음). 돌려주는 값: (시도, 완료), 각각 {('2026-12', 'mobile'|'pc'): 사람 수}
    """
    from google.analytics import data_v1alpha as A
    cli = A.AlphaAnalyticsDataClient(credentials=_CREDS)
    param = mv['param'].split(':', 1)[-1]
    tried, done = defaultdict(int), defaultdict(int)

    def step(name, event, value=None):
        if value is None:
            return A.FunnelStep(name=name, filter_expression=A.FunnelFilterExpression(
                funnel_event_filter=A.FunnelEventFilter(event_name=event)))
        pf = A.FunnelParameterFilterExpression(funnel_parameter_filter=A.FunnelParameterFilter(
            event_parameter_name=param, string_filter=A.StringFilter(match_type=A.StringFilter.MatchType.EXACT, value=value)))
        return A.FunnelStep(name=name, filter_expression=A.FunnelFilterExpression(
            funnel_event_filter=A.FunnelEventFilter(event_name=event, funnel_parameter_filter_expression=pf)))

    for ms, me in month_ranges(start, end):
        for value in mv['values']:
            req = A.RunFunnelReportRequest(
                property=f'properties/{prop}', date_ranges=[A.DateRange(start_date=ms, end_date=me)],
                funnel=A.Funnel(steps=[step('start', mv['funnel_start_event'], value), step('done', mv['event'])]),
                funnel_breakdown=A.FunnelBreakdown(breakdown_dimension=A.Dimension(name='deviceCategory')))
            for r in cli.run_funnel_report(req).funnel_table.rows:
                step_name, device = r.dimension_values[0].value, r.dimension_values[1].value
                if device != 'RESERVED_TOTAL':
                    out = done if step_name.endswith('done') else tried
                    out[(ms[:7], 'pc' if device == 'desktop' else 'mobile')] += int(r.metric_values[0].value)
    return tried, done


def ym(v):  # '202612' -> '2026-12'
    return f'{v[:4]}-{v[4:]}'


def ymd(v):  # '20261201' -> '2026-12-01'
    return f'{v[:4]}-{v[4:6]}-{v[6:]}'


def nested():
    return defaultdict(lambda: defaultdict(int))


# ---------- 홈페이지 GA4 ----------
FIRST_USER_DIMS = ['firstUserDefaultChannelGroup', 'firstUserSource', 'firstUserMedium', 'firstUserCampaignName']


def landing(client, prop, start, end, rules):
    inflow, signup = nested(), nested()
    row_of = lambda g, s, m, c: dict(group=g, source=s, medium=m, campaign=c)

    for m, g, s, md, c, n in report(client, prop, start, end, ['yearMonth'] + FIRST_USER_DIMS):
        inflow[ym(m)][classify(row_of(g, s, md, c), rules)] += n

    ev = rules['signup_events']
    for m, g, s, md, c, n in report(client, prop, start, end, ['yearMonth'] + FIRST_USER_DIMS, flt=f_in('eventName', ev)):
        signup[ym(m)][classify(row_of(g, s, md, c), rules)] += n

    # 카페24 앱 가입 시도·완료(signup_entry = cafe24_app)는 따로 보여준다.
    # enabled=true면 앱 가입을 카페24로 센다. 랜딩을 거치지 않으므로 유입 = 가입 시도, 가입 = 가입 완료(GA4 탐색 '회원가입 유입경로').
    # 광고·검색 등 유입 채널이 확인된 사람은 그 채널에 그대로 두고, Direct로 잡힌 사람만 카페24에 더한다.
    # keep_from=true면 Direct 숫자는 줄이지 않는다(같은 사람이 양쪽에 있어 채널 합 > 전체. 전체는 totals를 쓴다).
    mv = rules['cafe24_signup_move']
    tried, done = cafe24_funnel(prop, start, end, mv)
    app = defaultdict(lambda: {'tried': 0, 'done': 0})
    for name, part in (('tried', tried), ('done', done)):
        for (k, _), n in part.items():
            app[k][name] += n
    parts = [(inflow, mv['funnel_start_event'], tried), (signup, mv['event'], done)] if mv['enabled'] else []
    for table, event, people in parts:
        total, covered = defaultdict(int), defaultdict(int)
        for (k, _), n in people.items():
            total[k] += n
        for m, g, s, md, c, n in report(client, prop, start, end, ['yearMonth'] + FIRST_USER_DIMS,
                                        flt=f_and(f_eq('eventName', event), f_in(mv['param'], mv['values']))):
            k, cid = ym(m), classify(row_of(g, s, md, c), rules)
            if cid != mv['from']:
                covered[k] += n
        for k, n in total.items():
            x = min(max(n - covered[k], 0), table[k].get(mv['from'], 0))
            table[k][mv['to']] += x
            if not mv['keep_from']:
                table[k][mv['from']] -= x

    dev_in, dev_su = nested(), nested()
    for m, d, n in report(client, prop, start, end, ['yearMonth', 'deviceCategory']):
        dev_in[ym(m)][DEVICE_NAMES.get(d, 'etc')] += n
    for m, d, n in report(client, prop, start, end, ['yearMonth', 'deviceCategory'], flt=f_in('eventName', ev)):
        dev_su[ym(m)][DEVICE_NAMES.get(d, 'etc')] += n

    daily = defaultdict(lambda: {'inflow': 0, 'signup': 0})
    for d, n in report(client, prop, start, end, ['date']):
        daily[ymd(d)]['inflow'] = n
    for d, n in report(client, prop, start, end, ['date'], flt=f_in('eventName', ev)):
        daily[ymd(d)]['signup'] = n

    # 월 전체(채널 합산 아님) 고유 사용자 수: KPI·가입률 분모용 + 세션·참여 세션(참여율)
    totals = {ym(m): {'inflow': n} for m, n in report(client, prop, start, end, ['yearMonth'])}
    for m, n in report(client, prop, start, end, ['yearMonth'], flt=f_in('eventName', ev)):
        totals.setdefault(ym(m), {})['signup'] = n
    for m, ses, eng in report(client, prop, start, end, ['yearMonth'], metric=['sessions', 'engagedSessions']):
        totals.setdefault(ym(m), {}).update(sessions=ses, engaged=eng)

    detail = channel_detail(client, prop, start, end, rules, row_of, [(p, e, n) for p, (_, e, n) in zip(('inflow_', 'signup_'), parts)])

    return {
        'channel': {k: {'inflow': dict(inflow[k]), 'signup': dict(signup[k])} for k in sorted(set(inflow) | set(signup))},
        'device': {k: {'inflow': dict(dev_in[k]), 'signup': dict(dev_su[k])} for k in sorted(set(dev_in) | set(dev_su))},
        'daily': dict(sorted(daily.items())),
        'totals': totals,
        'channel_detail': detail,
        'cafe24_app': dict(sorted(app.items())),
    }


def channel_detail(client, prop, start, end, rules, row_of, app_parts):
    """채널별 상세: 세션·참여 세션(참여율), 기기별 유입·가입 사용자. 기기: PC(desktop) / 모바일(그 외, 태블릿 포함)."""
    dev = lambda d: 'pc' if d == 'desktop' else 'mobile'
    blank = lambda: {'sessions': 0, 'engaged': 0, 'inflow_mobile': 0, 'inflow_pc': 0, 'signup_mobile': 0, 'signup_pc': 0}
    det = defaultdict(lambda: defaultdict(blank))
    dims = ['yearMonth'] + FIRST_USER_DIMS
    for m, g, s, md, c, ses, eng in report(client, prop, start, end, dims, metric=['sessions', 'engagedSessions']):
        x = det[ym(m)][classify(row_of(g, s, md, c), rules)]
        x['sessions'] += ses
        x['engaged'] += eng
    for m, g, s, md, c, d, n in report(client, prop, start, end, dims + ['deviceCategory']):
        det[ym(m)][classify(row_of(g, s, md, c), rules)]['inflow_' + dev(d)] += n
    ev = rules['signup_events']
    for m, g, s, md, c, d, n in report(client, prop, start, end, dims + ['deviceCategory'], flt=f_in('eventName', ev)):
        det[ym(m)][classify(row_of(g, s, md, c), rules)]['signup_' + dev(d)] += n

    # 카페24 앱 가입 시도·완료를 기기별로 카페24에 더함 (채널별 합계와 같은 방식)
    mv = rules['cafe24_signup_move']
    for prefix, event, people in app_parts:
        covered = defaultdict(int)
        for m, g, s, md, c, d, n in report(client, prop, start, end, dims + ['deviceCategory'],
                                           flt=f_and(f_eq('eventName', event), f_in(mv['param'], mv['values']))):
            if classify(row_of(g, s, md, c), rules) != mv['from']:
                covered[(ym(m), dev(d))] += n
        for (k, d), n in people.items():
            key = prefix + d
            x = min(max(n - covered[(k, d)], 0), det[k][mv['from']][key])
            det[k][mv['to']][key] += x
            if not mv['keep_from']:
                det[k][mv['from']][key] -= x
    return {k: {c: dict(v) for c, v in chs.items()} for k, chs in sorted(det.items())}


# ---------- 콘솔 GA4 (Phase 1 유입 꼬리표) ----------
def signup_methods(client, prop, start, end):
    """콘솔 GA4: 월 → 가입 수단(method: google/naver/email/cafe24/nhn …) → 가입자 수."""
    out = defaultdict(lambda: defaultdict(int))
    flt = f_and(f_eq('eventName', 'auth_complete'), f_eq('customEvent:auth_type', 'signup'))
    for m, method, n in report(client, prop, start, end, ['yearMonth', 'customEvent:method'], flt=flt):
        key = (method or '').strip().lower()
        out[ym(m)][key if key and key != '(not set)' else 'unknown'] += n
    return {k: dict(v) for k, v in sorted(out.items())}


# ---------- 광고비 ----------
def ad_spend(rules):
    name_to_id = {c['name']: c['id'] for c in rules['channels']}
    out = {}
    path = os.path.join(ROOT, 'config', 'ad_spend.csv')
    with open(path, encoding='utf-8-sig') as f:
        for row in csv.DictReader(f):
            month = (row.pop('월') or '').strip()
            if not month:
                continue
            out[month] = {name_to_id[k.strip()]: float(v) * 10000 for k, v in row.items()
                          if k and k.strip() in name_to_id and (v or '').strip()}
    return out


def main():
    cfg = json.load(open(os.path.join(ROOT, 'config', 'dashboard.json'), encoding='utf-8'))
    rules = load_rules()
    end = os.environ.get('REPORT_DATE') or (datetime.now(KST).date() - timedelta(days=1)).isoformat()
    start = cfg['start_date']
    if end < start:
        sys.exit(f'기간이 아직 시작되지 않았습니다: {start} ~ {end}')
    client = make_client()

    data = {
        'updated_at': datetime.now(KST).strftime('%Y-%m-%d %H:%M'),
        'period': {'start': start, 'end': end},
        'config': {k: cfg[k] for k in ('year', 'paid_baseline', 'paid_baseline_date', 'paid_target', 'console_attribution_since')},
        'channels': [{'id': c['id'], 'name': c['name']} for c in rules['channels']],
        'ads_members': rules['ads_group']['members'],
        'landing': landing(client, cfg['ga4_landing_property'], start, end, rules),
        'signup_methods': signup_methods(client, cfg['ga4_console_property'], start, end),
        'ad_spend': ad_spend(rules),
    }
    out = os.path.join(ROOT, 'data', 'data.json')
    os.makedirs(os.path.dirname(out), exist_ok=True)
    with open(out, 'w', encoding='utf-8') as f:
        json.dump(data, f, ensure_ascii=False, indent=1)
    print(f'완료: {start} ~ {end} → {os.path.relpath(out, os.path.dirname(ROOT))}')


if __name__ == '__main__':
    main()
