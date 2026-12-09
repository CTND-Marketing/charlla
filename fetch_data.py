"""
매일 자동 데이터 수집 (GitHub Actions에서 inject.py 전에 실행)

- GA4 → data/YYYY-MM/visitors.csv, events.csv (월초~기준일 누적)
- GA4 → data/YYYY-MM/manual.json 의 "날짜", "주차별_방문자수" 갱신
        (광고비·광고 가입수 등 나머지 수동 항목은 그대로 유지)
- Metabase → data/YYYY-MM/metabase.xlsx (Secrets가 설정된 경우에만)

기준일: 한국시간 어제. 환경변수 REPORT_DATE=YYYY-MM-DD 로 지정 가능.

필요한 환경변수 (GitHub Secrets)
  GA4_CREDENTIALS      서비스 계정 JSON 전체 (필수)
  GA4_PROPERTY_ID      기본값 374065539 (charlla)
  METABASE_URL         예: https://metabase.example.com   (선택)
  METABASE_API_KEY     Metabase API 키                    (선택)
  METABASE_CARD_ID     가입자 목록 질문(Question) 번호      (선택)
"""
import calendar
import csv
import io
import json
import os
import sys
import urllib.request
from datetime import date, datetime, timedelta, timezone

PROPERTY_ID = os.environ.get('GA4_PROPERTY_ID') or '374065539'
KST = timezone(timedelta(hours=9))

# inject.py의 stage_map에 쓰이는 이벤트 계열만 가져옴
EVENT_REGEX = r'ga4.*|.*sign.*'


def get_week_ranges(year, month):
    """inject.py와 동일한 주차 규칙: 1주차는 1일~첫 수요일(3일 이하면 다음 수요일까지)"""
    d = date(year, month, 1)
    while d.weekday() != 2:
        d += timedelta(days=1)
    first_wed = d.day
    last_day = calendar.monthrange(year, month)[1]
    if first_wed <= 3:
        first_wed += 7
    return [
        (1, min(first_wed, last_day)),
        (first_wed + 1, min(first_wed + 7, last_day)),
        (first_wed + 8, min(first_wed + 14, last_day)),
        (first_wed + 15, last_day),
    ]


def report_date():
    if os.environ.get('REPORT_DATE'):
        return date.fromisoformat(os.environ['REPORT_DATE'])
    return datetime.now(KST).date() - timedelta(days=1)


# ── GA4 ─────────────────────────────────────────────────────────────
def ga4_client():
    from google.analytics.data_v1beta import BetaAnalyticsDataClient
    from google.oauth2 import service_account

    raw = os.environ.get('GA4_CREDENTIALS')
    if not raw:
        sys.exit('GA4_CREDENTIALS 환경변수가 없습니다 (GitHub Secrets 확인)')
    creds = service_account.Credentials.from_service_account_info(
        json.loads(raw),
        scopes=['https://www.googleapis.com/auth/analytics.readonly'],
    )
    return BetaAnalyticsDataClient(credentials=creds)


def run(client, start, end, dims, metric='totalUsers', dim_filter=None, ranges=None):
    from google.analytics.data_v1beta.types import (
        DateRange, Dimension, Metric, RunReportRequest,
    )
    req = RunReportRequest(
        property=f'properties/{PROPERTY_ID}',
        date_ranges=ranges or [DateRange(start_date=str(start), end_date=str(end))],
        dimensions=[Dimension(name=d) for d in dims],
        metrics=[Metric(name=metric)],
        limit=100000,
    )
    if dim_filter is not None:
        req.dimension_filter = dim_filter
    resp = client.run_report(req)
    return [
        ([v.value for v in r.dimension_values], int(r.metric_values[0].value))
        for r in resp.rows
    ]


def write_euckr_csv(path, header, rows):
    buf = io.StringIO()
    w = csv.writer(buf, lineterminator='\n')
    w.writerow(header)
    w.writerows(rows)
    # inject.py가 euc-kr로 읽으므로 동일 인코딩으로 저장
    with open(path, 'wb') as f:
        f.write(buf.getvalue().encode('euc-kr', errors='replace'))


def fetch_visitors(client, start, end, folder):
    rows = run(client, start, end,
               ['firstUserDefaultChannelGroup', 'firstUserSource', 'firstUserMedium'])
    rows.sort(key=lambda r: -r[1])
    write_euckr_csv(f'{folder}/visitors.csv', ['구분', '소스', '매체', '사용자수'],
                    [[g, s, m, n] for (g, s, m), n in rows])
    print(f'visitors.csv: {len(rows)}행, 합계 {sum(n for _, n in rows)}명')


def fetch_events(client, start, end, folder):
    from google.analytics.data_v1beta.types import Filter, FilterExpression
    flt = FilterExpression(filter=Filter(
        field_name='eventName',
        string_filter=Filter.StringFilter(
            match_type=Filter.StringFilter.MatchType.FULL_REGEXP,
            value=EVENT_REGEX,
        ),
    ))
    rows = run(client, start, end, ['eventName', 'firstUserSourceMedium'], dim_filter=flt)
    out = []
    for (ev, sm), n in rows:
        # 기존 수동 내보내기와 같은 형태: "google / cpc" → 소스, 매체
        src, _, med = sm.partition(' / ')
        out.append([ev, src, med, n])
    out.sort(key=lambda r: (r[0], r[1]))
    write_euckr_csv(f'{folder}/events.csv', ['이벤트', '소스', '매체', '사용자수'], out)
    su = sum(r[3] for r in out if r[0] == 'sign_up')
    print(f'events.csv: {len(out)}행, sign_up {su}명')


def weekly_visitors(client, d):
    from google.analytics.data_v1beta.types import DateRange
    ranges = []
    for i, (s, e) in enumerate(get_week_ranges(d.year, d.month)):
        if s > d.day:
            break
        ranges.append(DateRange(
            start_date=str(date(d.year, d.month, s)),
            end_date=str(date(d.year, d.month, min(e, d.day))),
            name=f'w{i}',
        ))
    result = [None, None, None, None]
    # 기간 4개까지 한 번에 요청 가능. 기간이 1개면 GA4가 dateRange 열을 붙이지 않음
    for dims, n in run(client, None, None, [], ranges=ranges):
        i = int(dims[0][1:]) if dims else 0
        result[i] = n
    for i in range(len(ranges)):
        if result[i] is None:
            result[i] = 0
    return result


# ── manual.json ─────────────────────────────────────────────────────
def update_manual(folder, d, weekly):
    path = f'{folder}/manual.json'
    if os.path.exists(path):
        with open(path, encoding='utf-8') as f:
            manual = json.load(f)
    else:
        # 새 달: 직전 달 광고비를 이어받고, 광고 가입수는 비워둠(GA4 값 사용)
        prev = sorted(p for p in os.listdir('data')
                      if len(p) == 7 and p[4] == '-' and f'data/{p}' < folder)
        manual = {}
        if prev:
            try:
                with open(f'data/{prev[-1]}/manual.json', encoding='utf-8') as f:
                    old = json.load(f)
                if '광고비_만원' in old:
                    manual['광고비_만원'] = old['광고비_만원']
            except (OSError, json.JSONDecodeError):
                pass
        print(f'!! 새 달 manual.json 생성 — 광고비/광고 가입수는 직접 확인 필요 ({path}) !!')

    manual = {'날짜': str(d), '주차별_방문자수': weekly,
              **{k: v for k, v in manual.items() if k not in ('날짜', '주차별_방문자수')}}
    with open(path, 'w', encoding='utf-8') as f:
        json.dump(manual, f, ensure_ascii=False, indent=2)
        f.write('\n')
    print(f'manual.json: 날짜={d}, 주차별_방문자수={weekly}')


# ── Metabase (선택) ─────────────────────────────────────────────────
def fetch_metabase(folder):
    url = os.environ.get('METABASE_URL', '').rstrip('/')
    key = os.environ.get('METABASE_API_KEY')
    card = os.environ.get('METABASE_CARD_ID')
    if not (url and key and card):
        print('Metabase: Secrets 미설정 → 기존 metabase.xlsx 사용')
        return
    req = urllib.request.Request(
        f'{url}/api/card/{card}/query/xlsx',
        method='POST',
        headers={'x-api-key': key},
    )
    with urllib.request.urlopen(req, timeout=120) as r:
        body = r.read()
    if not body.startswith(b'PK'):  # xlsx(zip)가 아니면 오류 응답
        sys.exit(f'Metabase 응답이 xlsx가 아닙니다: {body[:200]!r}')
    with open(f'{folder}/metabase.xlsx', 'wb') as f:
        f.write(body)
    print(f'metabase.xlsx: {len(body):,} bytes')


def main():
    d = report_date()
    folder = f'data/{d:%Y-%m}'
    os.makedirs(folder, exist_ok=True)
    start = d.replace(day=1)
    print(f'기준일 {d} (집계 {start} ~ {d}) → {folder}')

    client = ga4_client()
    fetch_visitors(client, start, d, folder)
    fetch_events(client, start, d, folder)
    update_manual(folder, d, weekly_visitors(client, d))
    fetch_metabase(folder)

    # 새 달 폴더에 metabase.xlsx가 없으면 직전 달 파일을 복사 (가입일 기준 집계라 누적 파일로 동작)
    if not os.path.exists(f'{folder}/metabase.xlsx'):
        prev = sorted(p for p in os.listdir('data')
                      if os.path.exists(f'data/{p}/metabase.xlsx') and f'data/{p}' < folder)
        if prev:
            import shutil
            shutil.copy(f'data/{prev[-1]}/metabase.xlsx', f'{folder}/metabase.xlsx')
            print(f'metabase.xlsx 없음 → data/{prev[-1]} 파일 복사 (이번 달 가입 반영 안 됨)')


if __name__ == '__main__':
    main()
