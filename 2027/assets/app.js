/* 찰나 마케팅 대시보드 — data/data.json을 읽어 화면을 그린다. */
(function () {
  'use strict';

  const COLORS = {
    ads: '#0F766E', google_kw: '#1D4ED8', gdn: '#8FB0F3', naver_kw: '#15803D', cafe24: '#F59E0B',
    direct: '#64748B', organic: '#A78BFA', ai: '#0EA5E9', sns: '#EC4899', etc: '#8D96A3',
  };
  const C_IN = '#3B82F6', C_SU = '#2E9E6B', C_PAID = '#B7791F';
  const DEVICES = [['pc', 'PC', '#1D4ED8'], ['mobile', '모바일', '#F59E0B'], ['tablet', '태블릿', '#8D96A3']];
  const NA = '연동 예정';

  let D, P, NAMES, ADS, ORDER, YEAR, MONTHS, AVAIL, PRE;  // P = data/paid.json (Metabase 리스트 합계, 없으면 null)
  const state = { page: 'overview', month: null, flow: 'all', sort: 'inflow', dir: 'desc', psort: 'signup', pdir: 'desc' };

  // ---------- 유틸 ----------
  const $ = (s, el = document) => el.querySelector(s);
  const fmt = n => (n == null || isNaN(n)) ? '–' : Math.round(n).toLocaleString('ko-KR');
  const pct = (a, b, d = 1) => b ? (a / b * 100).toFixed(d) + '%' : '–';
  const won = n => (n == null || !isFinite(n)) ? '–' : fmt(n) + '원';
  const man = n => n ? fmt(n / 10000) + '만원' : '–';
  const sum = o => Object.values(o || {}).reduce((a, b) => a + b, 0);
  const esc = s => String(s).replace(/[&<>"]/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]));
  const mLabel = m => (+m.slice(0, 4) === YEAR ? '' : `${m.slice(2, 4)}년 `) + `${+m.slice(5)}월`;
  const fLabel = m => `${m.slice(2, 4)}년 ${+m.slice(5)}월`;
  const tipAttr = html => ` data-tip="${esc(html)}"`;
  const sq = c => `<span class="tsq" style="background:${c}"></span>`;
  const tipHtml = (title, rows) => `<b>${title}</b>` + rows.map(([c, k, v]) => `<br>${c ? sq(c) : ''}${k}: ${v}`).join('');

  function niceMax(v) {
    if (v <= 0) return 4;
    const p = Math.pow(10, Math.floor(Math.log10(v)));
    for (const m of [1, 1.5, 2, 2.5, 3, 4, 5, 6, 8, 10]) if (m * p >= v) return m * p;
    return 10 * p;
  }

  // ---------- 데이터 묶기 ----------
  function months(list) { return list.filter(m => AVAIL.includes(m) || PRE.includes(m)); }
  function landingCh(ms) {
    const r = { inflow: {}, signup: {} };
    for (const m of ms) {
      const x = D.landing.channel[m] || { inflow: {}, signup: {} };
      for (const k of ['inflow', 'signup']) for (const [c, v] of Object.entries(x[k])) r[k][c] = (r[k][c] || 0) + v;
    }
    return r;
  }
  function landingDev(ms) {
    const r = { inflow: {}, signup: {} };
    for (const m of ms) {
      const x = D.landing.device[m] || { inflow: {}, signup: {} };
      for (const k of ['inflow', 'signup']) for (const [c, v] of Object.entries(x[k])) r[k][c] = (r[k][c] || 0) + v;
    }
    return r;
  }
  function totals(ms) {
    let inflow = 0, signup = 0;
    for (const m of ms) { const t = D.landing.totals[m] || {}; inflow += t.inflow || 0; signup += t.signup || 0; }
    return { inflow, signup };
  }
  function spend(ms) {
    const r = {};
    for (const m of ms) for (const [c, v] of Object.entries(D.ad_spend[m] || {})) r[c] = (r[c] || 0) + v;
    return r;
  }
  const adsSum = o => ADS.reduce((a, c) => a + (o[c] || 0), 0);

  // ---------- 공통 조각 ----------
  // Metabase 가입자 수 (가입한 달 기준). 파일이 없으면 null
  const mbSignup = ms => P ? ms.reduce((n, m) => n + ((P.cohort[m] || {}).signup || 0), 0) : null;
  // 회원가입·회원가입률 카드 두 장 (GA4 | Metabase)
  function signupCards(ms, t) {
    const mb = mbSignup(ms);
    return kpiSplit('회원가입', fmt(t.signup) + '명', mb == null ? NA : fmt(mb) + '명') +
      kpiSplit('회원가입률', pct(t.signup, t.inflow, 2), mb == null ? NA : pct(mb, t.inflow, 2));
  }
  // 카드 안 한 칸: 색 점 + 데이터 출처 + 숫자
  const srcCell = (dot, name, v) => `<div><p class="lbl" style="font-size:12px"><span class="cdot" style="background:${dot}"></span>${name}</p>` +
    (v === NA ? `<p class="kv na" style="margin-top:8px">${NA}</p>` : `<p class="kv sm">${v}</p>`) + '</div>';
  const kpiSrc = (label, src, v, foot) => `<div class="kpi ${kpiTone(label)}"><p class="lbl">${label}</p><div class="split">${srcCell(src === 'GA4' ? '#3B82F6' : '#16A34A', src, v)}</div>${foot ? `<p class="sub kfoot">${foot}</p>` : ''}</div>`;
  // 카드 배경색은 차트와 같은 지표별 색 (유입 파랑, 회원가입 초록, 유료 보라)
  function kpiTone(label) { return label === '총 유입' ? 'k-in' : label.startsWith('회원가입') ? 'k-su' : 'k-paid'; }
  function kpiSplit(label, a, b) {
    return `<div class="kpi w ${kpiTone(label)}"><p class="lbl">${label}</p><div class="split">${srcCell('#3B82F6', 'GA4', a)}${srcCell('#16A34A', 'Metabase', b)}</div></div>`;
  }
  function monthPills(note) {
    const btns = PRE.concat(MONTHS).map(m => {
      const ok = AVAIL.includes(m) || PRE.includes(m);
      return `<button type="button" class="mt${m === state.month ? ' on' : ''}" data-month="${m}"${ok ? '' : ' disabled'} aria-pressed="${m === state.month}">${mLabel(m)}</button>`;
    }).join('');
    return `<div class="months" role="group" aria-label="기준 월">${btns}</div>` + (note ? `<p class="pill-note">${note}</p>` : '');
  }
  function barCell(v, max, color, extra, bold) {
    const w = max ? Math.max(0, Math.min(100, v / max * 100)) : 0;
    return `<td${bold ? ' style="font-weight:700"' : ''}><div class="bc"><div class="bt"><div class="bf" style="width:${w}%;background:${color}"></div></div><span class="bn">${extra}</span></div></td>`;
  }
  function placeholder(msg) {
    return `<div class="ph"><b style="color:#4B5563">${msg}</b><span style="font-size:12px">Metabase 데이터 연동 후 표시됩니다</span></div>`;
  }

  // ---------- 차트: 막대 + 선 (월별·일별 공용) ----------
  function comboChart(o) {
    // o: labels[], bars[], line[], muted[](bool), shade[](bool), today(idx|null), tips[], leftTitle, rightTitle, barColor, lineColor
    const W = 990, H = 290, L = 50, R = 940, T = 40, B = 250, n = o.labels.length;
    const bw = (R - L) / n, barW = Math.min(36, bw * 0.62);
    const maxB = niceMax(Math.max(1, ...o.bars.filter(v => v != null)));
    const maxL = niceMax(Math.max(1, ...o.line.filter(v => v != null)));
    const yB = v => B - v / maxB * (B - T), yL = v => B - v / maxL * (B - T);
    let s = `<svg viewBox="0 0 ${W} ${H}" role="img" aria-label="${esc(o.aria || '')}">`;
    o.shade && o.shade.forEach((on, i) => { if (on) s += `<rect x="${L + i * bw}" y="${T}" width="${bw}" height="${B - T}" fill="#F3F7FF"/>`; });
    s += '<g stroke="#EAEFF8">';
    for (let k = 1; k <= 3; k++) s += `<line x1="${L}" y1="${B - k * (B - T) / 3}" x2="${R}" y2="${B - k * (B - T) / 3}"/>`;
    s += `</g><line x1="${L}" y1="${B}" x2="${R}" y2="${B}" stroke="#D5DBE4"/>`;
    s += `<g font-size="12" fill="#4B5563" font-weight="500"><text x="0" y="22">${o.leftTitle}</text><text x="${W}" y="22" text-anchor="end">${o.rightTitle}</text></g>`;
    s += '<g font-size="12" fill="#4B5563">';
    for (let k = 0; k <= 3; k++) {
      const y = B - k * (B - T) / 3 + 4;
      s += `<text x="${L - 6}" y="${y}" text-anchor="end">${fmt(maxB * k / 3)}</text><text x="${R + 6}" y="${y}">${fmt(maxL * k / 3)}</text>`;
    }
    s += '</g>';
    o.bars.forEach((v, i) => { if (v) s += `<rect x="${L + i * bw + (bw - barW) / 2}" y="${yB(v)}" width="${barW}" height="${B - yB(v)}" rx="2" fill="${o.barColor}"/>`; });
    const pts = o.line.map((v, i) => v == null ? null : [L + i * bw + bw / 2, yL(v)]).filter(Boolean);
    if (pts.length > 1) s += `<polyline fill="none" stroke="${o.lineColor}" stroke-width="2" stroke-linejoin="round" points="${pts.map(p => p.join(',')).join(' ')}"/>`;
    pts.forEach(p => { s += `<circle cx="${p[0]}" cy="${p[1]}" r="4" fill="${o.lineColor}" stroke="#fff" stroke-width="2"/>`; });
    if (o.today != null) {
      const x = L + o.today * bw;
      s += `<line x1="${x}" y1="${T}" x2="${x}" y2="${B}" stroke="#111827" stroke-width="1.5" stroke-dasharray="4 4" opacity=".6"/><text x="${x + 6}" y="${T + 14}" font-size="12" fill="#3D4654">${o.todayLabel || ''}</text>`;
    }
    s += '<g font-size="11" text-anchor="middle">';
    o.labels.forEach((t, i) => { s += `<text x="${L + i * bw + bw / 2}" y="${B + 18}" fill="${o.muted[i] ? '#A8B0BC' : '#4B5563'}">${t}</text>`; });
    s += '</g>';
    o.tips.forEach((t, i) => { if (t) s += `<rect x="${L + i * bw}" y="${T - 10}" width="${bw}" height="${B - T + 30}" fill="transparent"${tipAttr(t)}/>`; });
    return s + '</svg>';
  }

  // ---------- 차트: 유입 → 가입 흐름 ----------
  // 띠와 막대 굵기 = 각 단계 안에서 그 채널이 차지하는 비중
  function flowChart(ch, real) {
    const ST = [['inflow', '유입', C_IN], ['signup', '가입', C_SU]];
    const val = (k, c) => (ch[k] || {})[c] || 0;
    const ids = ORDER.filter(c => ST.some(([k]) => val(k, c))).sort((a, b) => val('inflow', b) - val('inflow', a));
    const W = 640, H = 430, T = 60, P = 10, gap = 10, nw = 14, minH = 12, X = [112, 520];
    const tot = ST.map(([k]) => sum(ch[k] || {}));  // 막대 비중용 채널 합. 머리글은 실제 인원(카페24 앱 가입은 카페24와 Direct 양쪽에 있어 합이 더 큼)
    const avail = H - T - P - gap * (ids.length - 1) - minH * ids.length;
    const pos = ST.map(([k], i) => {
      let y = T; const out = {};
      for (const c of ids) if (val(k, c)) { const h = minH + avail * val(k, c) / tot[i]; out[c] = [y, h]; y += h + gap; }
      return out;
    });
    let s = `<svg class="fit" style="min-width:490px" viewBox="0 0 ${W} ${H}" role="img" aria-label="채널별 유입에서 가입으로 이어지는 흐름">` +
      ST.map(([, name], i) => `<text x="${X[i]}" y="18" style="font-size:calc(14px*var(--fz,1))" font-weight="700" fill="#3D4654">${name}</text>` +
        `<text x="${X[i]}" y="38" style="font-size:calc(13px*var(--fz,1))" fill="#4B5563">${fmt(real[ST[i][0]])}명${i ? ` (${pct(real.signup, real.inflow)})` : ''}</text>`).join('');
    for (const c of ids) {
      const col = COLORS[c], v = ST.map(([k]) => val(k, c));
      const tip = tipAttr(tipHtml(NAMES[c], [...ST.map(([, name, dot], i) => [dot, name, `${fmt(v[i])}명 (${pct(v[i], tot[i])})`]),
        [null, '가입률', pct(v[1], v[0])]]));
      const a = pos[0][c], b = pos[1][c];
      if (a && b) {
        const x0 = X[0] + nw, x1 = X[1], mx = (x0 + x1) / 2;
        s += `<path d="M${x0},${a[0]} C${mx},${a[0]} ${mx},${b[0]} ${x1},${b[0]} L${x1},${b[0] + b[1]} C${mx},${b[0] + b[1]} ${mx},${a[0] + a[1]} ${x0},${a[0] + a[1]} Z" fill="${col}" opacity=".28"${tip}/>`;
      }
      pos.forEach((p, i) => { if (p[c]) s += `<rect x="${X[i]}" y="${p[c][0]}" width="${nw}" height="${p[c][1]}" fill="${col}" rx="2"${tip}/>`; });
      if (a) s += `<text x="${X[0] - 8}" y="${a[0] + a[1] / 2 + 4}" text-anchor="end" style="font-size:calc(14px*var(--fz,1))" fill="#111827">${NAMES[c]}</text>`;
      // 막대 옆 숫자: 유입 인원 / 가입 인원 (가입률)
      [a, b].forEach((q, i) => { if (q) s += `<text class="sf-n" x="${X[i] + nw + 6}" y="${q[0] + q[1] / 2 + 4}" style="font-size:calc(13px*var(--fz,1))" fill="#111827" pointer-events="none">${fmt(v[i])}${i && v[0] ? ` <tspan fill="#4B5563">(${pct(v[1], v[0])})</tspan>` : ''}</text>`; });
    }
    return s + '</svg>';
  }

  // ---------- 흐름 그래프 아래: 카페24 앱 가입 시도 → 완료 ----------
  // 앱 고객은 랜딩을 거치지 않으므로 가입 시도를 유입으로 보고 카페24에 넣는다(fetch_ga4.py). 여기서는 앱 안의 두 단계만 따로 보여준다
  function cafe24App(ms) {
    const a = { tried: 0, done: 0 };
    for (const m of ms) { const x = (D.landing.cafe24_app || {})[m]; if (x) { a.tried += x.tried; a.done += x.done; } }
    if (!a.tried) return '';
    const n = (k, v) => `<span style="white-space:nowrap">${k} <b style="font-size:18px;color:#111827;margin-left:4px">${v}</b></span>`;
    return `<div style="display:flex;flex-wrap:wrap;align-items:center;gap:8px 20px;margin-top:20px;padding:14px 18px;background:#FFF8EB;border-radius:10px;font-size:13px;color:#4B5563">` +
      `<b style="font-size:14px;color:#111827"><span class="dot" style="background:${COLORS.cafe24}"></span>카페24 앱 가입</b>` +
      `${n('가입 시도', fmt(a.tried) + '명')}<span aria-hidden="true">→</span>${n('가입 완료', fmt(a.done) + '명')}${n('완료율', pct(a.done, a.tried))}` +
      `<span style="font-size:12px">위 그래프의 카페24에 포함된 인원입니다.</span></div>`;
  }

  // ---------- 차트: 채널별 유입 → 가입 → 유료 전환 (3단계 흐름) ----------
  // paid: { 채널: 유료 전환 수 }. 그 달 '가입자' 중 지금까지 유료 전환한 사람(언제 결제했든 가입한 달에 센다). 없으면 null
  // 그 달 가입자의 유료 전환 집계가 끝나는 때 = 다음 달 말 (무료 체험 30일). open: 아직 집계 중
  function trial(m) {
    const [y, mo] = m.split('-').map(Number);
    return { open: new Date((P ? P.updated : D.period.end).slice(0, 10)) < new Date(Date.UTC(y, mo + 1, 1)), label: `${mo % 12 + 1}월 말` };
  }
  function basisNote(m) {
    const tr = trial(m);
    return `<b>${Number(m.slice(5))}월 가입 고객</b> 기준으로 유료 전환은 <b>${tr.label}</b>에 집계가 ${tr.open ? '완료됩니다' : '완료되었습니다'}.`;
  }
  function cohortPaid(ms) {
    if (!P) return null;
    const out = { signup: {}, paid: {}, total: { signup: 0, paid: 0 } };  // 모두 Metabase. 채널별 고객 수와 실제 전체 인원
    for (const m of ms) {
      const c = P.cohort[m];
      if (c) for (const key of ['signup', 'paid']) { out.total[key] += c[key]; for (const [k, v] of Object.entries(c.channel[key])) out[key][k] = (out[key][k] || 0) + v; }
    }
    return out;
  }
  // co: cohortPaid 결과. 유료 전환율은 모두 Metabase 가입으로 나눈다 (가입 칸의 인원은 GA4)
  function flow3(ch, tot, co) {
    const paid = co && co.paid, mbs = co ? co.signup : {};
    const ids = ORDER.filter(c => (ch.inflow[c] || 0) > 0 || (ch.signup[c] || 0) > 0 || (paid && paid[c] > 0))
      .sort((a, b) => (ch.inflow[b] || 0) - (ch.inflow[a] || 0));
    const W = 990, H = 500, T = 92, P = 6, gap = 3, minH = 3, nw = 22;
    const X = [150, 484, 818];
    const vin = c => ch.inflow[c] || 0, vsu = c => ch.signup[c] || 0, vpa = c => (paid || {})[c] || 0;
    const sin = ids.reduce((a, c) => a + vin(c), 0), ssu = ids.reduce((a, c) => a + vsu(c), 0), spa = ids.reduce((a, c) => a + vpa(c), 0);
    const share = (v, s) => s ? Math.round(v / s * 100) + '%' : '–';
    // 각 칸의 노드 높이·위치
    const layout = (val, s) => {
      const list = ids.filter(c => val(c) > 0), avail = H - T - P - gap * Math.max(0, list.length - 1) - minH * list.length;
      let y = T; const out = {};
      for (const c of list) { const h = minH + avail * val(c) / (s || 1); out[c] = [y, h]; y += h + gap; }
      return out;
    };
    const L0 = layout(vin, sin), L1 = layout(vsu, ssu), L2 = paid ? layout(vpa, spa) : {};
    const band = (xa, ya, ha, xb, yb, hb, col, tip) => {
      const mx = (xa + xb) / 2;
      return `<path d="M${xa},${ya} C${mx},${ya} ${mx},${yb} ${xb},${yb} L${xb},${yb + hb} C${mx},${yb + hb} ${mx},${ya + ha} ${xa},${ya + ha} Z" fill="${col}" opacity=".26"${tipAttr(tip)}/>`;
    };
    let s = `<svg viewBox="0 0 ${W} ${H}" role="img" aria-label="채널별 유입에서 가입, 유료 전환으로 이어지는 흐름">`;
    // 머리글: 단계 합계와 단계 사이 전환율
    const head = (x, label, val) => `<text x="${x + nw / 2}" y="22" text-anchor="middle" font-size="13" fill="#4B5563">${label}</text>
      <text x="${x + nw / 2}" y="58" text-anchor="middle" font-size="30" font-weight="800" fill="${val === '–' ? '#A8B0BC' : '#111827'}">${val}</text>`;
    const arrow = (xa, xb, label, val) => `<text x="${(xa + xb) / 2}" y="22" text-anchor="middle" font-size="12" fill="#4B5563">${label}</text>
      <text x="${(xa + xb) / 2}" y="44" text-anchor="middle" font-size="18" font-weight="700" fill="${val === '–' ? '#A8B0BC' : '#2B5BD7'}">${val}</text>
      <line x1="${xa}" y1="62" x2="${xb - 2}" y2="62" stroke="#9DB6F0" stroke-width="1.5"/><path d="M${xb - 9},57 L${xb - 1},62 L${xb - 9},67" fill="none" stroke="#9DB6F0" stroke-width="1.5"/>`;
    s += head(X[0], '유입', fmt(tot.inflow)) + head(X[1], '가입', fmt(tot.signup)) + head(X[2], '유료 전환', paid ? fmt(co.total.paid) : '–');
    s += arrow(X[0] + 70, X[1] - 50, '가입률', pct(tot.signup, tot.inflow)) + arrow(X[1] + 70, X[2] - 50, '유료 전환율', paid ? pct(co.total.paid, co.total.signup) : '–');
    const tips = Object.fromEntries(ids.map(c => [c, tipHtml(NAMES[c], [[C_IN, '유입', `${fmt(vin(c))}명 (${share(vin(c), sin)})`], [C_SU, '가입', `${fmt(vsu(c))}명 (${share(vsu(c), ssu)})`],
      [null, '가입률', pct(vsu(c), vin(c))], [C_PAID, '유료 전환', paid ? `${fmt(vpa(c))}명 (${share(vpa(c), spa)})` : NA], [null, '유료 전환율', paid ? `${pct(vpa(c), mbs[c] || 0)} (Metabase 가입 ${fmt(mbs[c] || 0)}명)` : NA]])]));
    // 띠
    for (const c of ids) {
      const col = COLORS[c], tip = tips[c];
      if (L0[c] && L1[c]) s += band(X[0] + nw, L0[c][0], L0[c][1], X[1], L1[c][0], L1[c][1], col, tip);
      if (L1[c] && L2[c]) s += band(X[1] + nw, L1[c][0], L1[c][1], X[2], L2[c][0], L2[c][1], col, tip);
    }
    // 노드와 이름표
    const node = (x, p, col, tip) => `<rect x="${x}" y="${p[0]}" width="${nw}" height="${p[1]}" fill="${col}"${tipAttr(tip)}/>`;
    const lbl = (x, y, anchor, txt, color = '#111827') => `<text x="${x}" y="${y}" text-anchor="${anchor}" font-size="13" fill="${color}" pointer-events="none">${txt}</text>`;
    // 채널 이름은 모두 왼쪽(유입) 칸에만 붙인다. 유입 막대가 얇아도 가입·유료 전환 칸에 보이는 채널이면 이름을 달고,
    // 이름표끼리 겹치지 않게 아래로 밀어낸 뒤 막대까지 가는 가는 선을 그린다.
    const big = c => (L0[c] && L0[c][1] >= 11) || (L1[c] && L1[c][1] >= 11) || (L2[c] && L2[c][1] >= 11);
    let lastY = -Infinity;
    for (const c of ids) {
      const col = COLORS[c], name = NAMES[c], tip = tips[c];
      if (L0[c]) {
        s += node(X[0], L0[c], col, tip);
        if (big(c)) {
          const cy = L0[c][0] + L0[c][1] / 2, y = Math.max(cy, lastY + 17);
          lastY = y;
          if (y - cy > 2) s += `<path d="M${X[0] - 8},${y} L${X[0] - 3},${y} L${X[0]},${cy}" fill="none" stroke="#B8C1CE" stroke-width="1"/>`;
          s += lbl(X[0] - 10, y + 5, 'end', `${name} <tspan font-weight="700">${share(vin(c), sin)}</tspan>`);
        }
      }
      if (L1[c]) {
        s += node(X[1], L1[c], col, tip);
        if (L1[c][1] >= 11) s += lbl(X[1] + nw + 10, L1[c][0] + L1[c][1] / 2 + 5, 'start', `<tspan font-weight="700">${share(vsu(c), ssu)}</tspan>`);
      }
      if (L2[c]) {
        s += node(X[2], L2[c], col, tip);
        if (L2[c][1] >= 11) s += lbl(X[2] + nw + 10, L2[c][0] + L2[c][1] / 2 + 5, 'start', `<tspan font-weight="700">${share(vpa(c), spa)}</tspan>`);
      }
    }
    if (!spa) {  // 유료 전환 칸이 비어 있을 때 자리 표시
      s += `<rect x="${X[2]}" y="${T}" width="${nw}" height="${H - T - P}" fill="#F3F7FF" stroke="#D5DBE4" stroke-dasharray="4 4"/>`;
      s += `<text x="${X[2] - 14}" y="${(T + H - P) / 2}" text-anchor="end" font-size="13" fill="#6B7280">${paid ? '아직 유료 전환 없음' : `Metabase ${NA}`}</text>`;
    }
    return s + '</svg>';
  }

  // 색 배지: 채널 값을 전체 평균과 비교 (회원가입·유료 전환 탭 공통)
  const LEVELS = '<span class="bdg b-hi">평균 이상</span> <span class="bdg b-up">평균</span> <span class="bdg b-mid">평균 이하</span>';
  function badge(val, avg, txt) {
    if (val == null || !avg) return txt;
    const k = val / avg, cls = k > 1.1 ? 'b-hi' : k >= 0.9 ? 'b-up' : 'b-mid';  // 평균 ±10% 안 = 평균
    return `<span class="bdg ${cls}">${txt}</span>`;
  }

  // ---------- 차트: 월별 100% 구성비 ----------
  // key: signup = GA4 회원가입, paid = 그 달 가입 고객 중 유료 전환(Metabase)
  function mixChart(key) {
    const name = key === 'paid' ? '유료 전환' : '회원가입', of = m => (key === 'paid' ? P && P.cohort[m] && P.cohort[m].channel.paid : (D.landing.channel[m] || {})[key]) || {};
    const OM = PRE.concat(MONTHS), W = 990, H = 250, L = 40, R = 980, T = 10, B = 210, n = OM.length, bw = (R - L) / n, barW = Math.min(44, bw * 0.6);
    let s = `<svg viewBox="0 0 ${W} ${H}" role="img" aria-label="월별 ${name} 채널 구성비">`;
    s += '<g font-size="11" fill="#4B5563" text-anchor="end">';
    for (let k = 0; k <= 4; k++) { const y = B - k * (B - T) / 4; s += `<text x="${L - 6}" y="${y + 4}">${k * 25}%</text><line x1="${L}" y1="${y}" x2="${R}" y2="${y}" stroke="#EAEFF8"/>`; }
    s += '</g>';
    OM.forEach((m, i) => {
      const x = L + i * bw + (bw - barW) / 2, ch = of(m), tot = sum(ch);
      const lx = L + i * bw + bw / 2;
      s += `<text font-size="11" text-anchor="middle" fill="${tot ? '#4B5563' : '#A8B0BC'}"><tspan x="${lx}" y="${B + 18}">${mLabel(m)}</tspan><tspan x="${lx}" y="${B + 33}">가입</tspan></text>`;
      if (!tot) return;
      let y = B;
      const rows = ORDER.filter(c => ch[c]).map(c => [COLORS[c], NAMES[c], `${fmt(ch[c])}명 (${pct(ch[c], tot, 0)})`]);
      const tip = tipHtml(`${fLabel(m)} ${key === 'paid' ? '가입 고객 중 유료 전환' : name} ${fmt(key === 'paid' ? P.cohort[m].paid : D.landing.totals[m].signup)}명`, rows);
      for (const c of ORDER) {
        const v = ch[c] || 0; if (!v) continue;
        const h = v / tot * (B - T); y -= h;
        s += `<rect x="${x}" y="${y}" width="${barW}" height="${h}" fill="${COLORS[c]}"${tipAttr(tip)}/>`;
        if (h > 16) s += `<text x="${x + barW / 2}" y="${y + h / 2 + 4}" font-size="10" text-anchor="middle" fill="#fff" pointer-events="none">${pct(v, tot, 0)}</text>`;
      }
    });
    if (!OM.some(m => sum(of(m)))) s += `<text x="${(L + R) / 2}" y="${(T + B) / 2}" font-size="14" text-anchor="middle" fill="#4B5563">아직 유료 전환이 없습니다</text>`;
    return s + '</svg>';
  }

  // ---------- 월별 유료 전환 · 해지 (결제·해지한 달 기준) ----------
  // 그 달의 { paid, churn, net }. 해지 파일이 없으면 churn·net은 null
  function paidMonth(m) {
    const x = P && (P.months[m] || (AVAIL.concat(PRE).includes(m) ? { paid: 0, churn: P.cum_paid == null ? null : 0 } : null));
    return x ? { paid: x.paid, churn: x.churn == null ? null : x.churn, net: x.churn == null ? null : x.paid - x.churn } : null;
  }

  // ---------- 차트: 월별 유료 전환(위) · 해지(아래) + 누적 유료 고객(꺾은선) ----------
  const C_NEW = '#6C72F0', C_CHURN = '#EF5350', C_CUM = '#15803D';
  function paidTrend() {
    const OM = PRE.concat(MONTHS), rows = OM.map(paidMonth), n = OM.length, base = D.config.paid_baseline, goal = D.config.paid_target;
    const W = 990, L = 46, R = 940, bw = (R - L) / n, bar = Math.min(46, bw * 0.66), cx = i => L + i * bw + bw / 2;
    // 위쪽 칸 = 누적 꺾은선(오른쪽 눈금), 아래쪽 칸 = 막대(왼쪽 눈금). 서로 겹치지 않게 나눈다
    const T1 = 44, B1 = 142, T2 = 176, B2 = 352;
    // 목표: 시작 시점(연도 시작 전 달) → 12월 말까지 매월 같은 수만큼
    const target = OM.map((m, i) => base + (goal - base) * (i - PRE.length + 1) / 12);
    // 실제 누적: 해지 파일이 있으면 최신 누적에서 뒤 달의 순증을 거꾸로 뺀다. 없으면 공식 확인 수치 한 점만
    const cum = OM.map(() => null), last = rows.reduce((a, r, i) => r ? i : a, -1);
    if (P && P.cum_paid != null) for (let i = last, v = P.cum_paid; i >= 0 && rows[i]; i--) { cum[i] = v; v -= rows[i].net; }
    else { const i = OM.indexOf(D.config.paid_baseline_date.slice(0, 7)); if (i >= 0) cum[i] = base; }
    const vals = cum.filter(v => v != null).concat(target), c0 = Math.floor(Math.min(...vals) / 100) * 100, c1 = Math.ceil(Math.max(...vals) / 100) * 100;
    const yc = v => B1 - (v - c0) / (c1 - c0) * (B1 - T1);
    const hi = Math.max(10, ...rows.map(r => r ? r.paid : 0)) * 1.15, lo = Math.max(10, ...rows.map(r => r && r.churn || 0)) * 1.3, y = v => T2 + (hi - v) / (hi + lo) * (B2 - T2);
    const step = [5, 10, 20, 25, 50, 100, 200].find(k => (hi + lo) / k <= 6) || 500;
    let s = `<svg viewBox="0 0 ${W} 384" role="img" aria-label="월별 유료 전환과 해지, 누적 유료 고객"><g font-size="12" fill="#4B5563">`;
    s += `<text x="0" y="${T2 - 10}">월별 (건)</text><text x="${W}" y="18" text-anchor="end">누적 (명)</text>`;
    for (const v of [c0, (c0 + c1) / 2, c1]) s += `<line x1="${L}" y1="${yc(v)}" x2="${R}" y2="${yc(v)}" stroke="#EAEFF8"/><text x="${R + 8}" y="${yc(v) + 4}">${fmt(v)}</text>`;
    for (let v = -Math.floor(lo / step) * step; v <= hi; v += step) s += `<line x1="${L}" y1="${y(v)}" x2="${R}" y2="${y(v)}" stroke="${v ? '#EAEFF8' : '#6B7280'}"/><text x="${L - 8}" y="${y(v) + 4}" text-anchor="end">${fmt(Math.abs(v))}</text>`;
    s += '</g>';
    const line = (arr, extra) => { const pts = arr.map((v, i) => v == null ? null : `${cx(i)},${yc(v)}`).filter(Boolean); return pts.length > 1 ? `<polyline fill="none" stroke="${C_CUM}" stroke-linejoin="round" points="${pts.join(' ')}" ${extra}/>` : ''; };
    s += line(target, 'stroke-width="1.5" stroke-dasharray="5 5" opacity=".55"') + line(cum, 'stroke-width="2.5"');
    s += `<circle cx="${cx(n - 1)}" cy="${yc(goal)}" r="4" fill="#fff" stroke="${C_CUM}" stroke-width="2"/><text class="sf-n" x="${cx(n - 1)}" y="${yc(goal) - 10}" font-size="13" font-weight="700" text-anchor="middle" fill="${C_CUM}">목표 ${fmt(goal)}명</text>`;
    OM.forEach((m, i) => {
      const r = rows[i], x = cx(i);
      const label = (v, yy, col) => `<text class="sf-n" x="${x}" y="${yy}" font-size="13" font-weight="700" text-anchor="middle" fill="${col}">${fmt(v)}</text>`;
      if (cum[i] != null) s += `<circle cx="${x}" cy="${yc(cum[i])}" r="4" fill="${C_CUM}"/>` + label(cum[i], yc(cum[i]) + (cum[i] < target[i] ? 19 : -10), C_CUM);
      if (r && r.paid) s += `<rect x="${x - bar / 2}" y="${y(r.paid)}" width="${bar}" height="${y(0) - y(r.paid)}" rx="3" fill="${C_NEW}"/>` + label(r.paid, y(r.paid) - 6, C_NEW);
      if (r && r.churn) s += `<rect x="${x - bar / 2}" y="${y(0)}" width="${bar}" height="${y(-r.churn) - y(0)}" rx="3" fill="${C_CHURN}"/>` + label(r.churn, y(-r.churn) + 15, C_CHURN);
      s += `<text x="${x}" y="376" font-size="12" text-anchor="middle" fill="${r ? '#3D4654' : '#A8B0BC'}">${mLabel(m)}</text>`;
      const tip = (r ? [[C_NEW, '유료 전환', fmt(r.paid) + '건'], [C_CHURN, '해지', r.churn == null ? NA : fmt(r.churn) + '건']] : [])
        .concat(cum[i] == null ? [] : [[C_CUM, '누적 유료 고객', fmt(cum[i]) + '명']], i >= PRE.length ? [[null, '누적 목표', fmt(target[i]) + '명']] : []);
      s += `<rect x="${L + i * bw}" y="${T1 - 20}" width="${bw}" height="${380 - T1 + 20}" fill="transparent"${tipAttr(tipHtml(fLabel(m), tip))}/>`;
    });
    return s + '</svg>';
  }

  // ---------- 표: 채널별 퍼널 ----------
  // ---------- 표: 채널별 유입 · 가입 (참여율·기기) ----------
  function channelDetailTable(m) {
    const ch = (D.landing.channel[m] || { inflow: {}, signup: {} }), det = (D.landing.channel_detail || {})[m] || {};
    const keys = ['sessions', 'engaged', 'inflow_mobile', 'inflow_pc', 'signup_mobile', 'signup_pc'];
    const raw = ids => { const r = { inflow: 0, signup: 0 }; keys.forEach(k => r[k] = 0);
      for (const c of ids) { r.inflow += ch.inflow[c] || 0; r.signup += ch.signup[c] || 0; keys.forEach(k => r[k] += (det[c] || {})[k] || 0); }
      return r; };
    const pct0 = (a, b) => b ? Math.round(a / b * 100) + '%' : '–';
    // 모바일 비중: 유입 → 가입. 가입 명수는 가입 숫자에 맞춰 기기 비율로 나눔(GA4 집계 오차 ±1 보정)
    const mobileCell = r => {
      const iTot = r.inflow_mobile + r.inflow_pc, sTot = r.signup_mobile + r.signup_pc;
      const sMo = sTot ? Math.round(r.signup * r.signup_mobile / sTot) : 0;
      const few = r.signup > 0 && r.signup < 5;
      const tip = tipHtml('기기별 유입 · 가입', [['#F59E0B', '유입', `모바일 ${fmt(r.inflow_mobile)}명 · PC ${fmt(r.inflow_pc)}명`],
        ['#1D4ED8', '가입', `모바일 ${fmt(sMo)}명 · PC ${fmt(r.signup - sMo)}명`]].concat(few ? [[null, '참고', '가입 5명 미만이라 비율 변동이 커요']] : []));
      const sTxt = r.signup && sTot ? pct0(sMo, r.signup) : '–';
      return `<td style="text-align:center"${tipAttr(tip)}>${pct0(r.inflow_mobile, iTot)} <span class="mut">→</span> <span${few ? ' class="mut"' : ''}>${sTxt}</span></td>`;
    };
    const tAll = D.landing.totals[m] || {};
    const avgEng = tAll.sessions ? tAll.engaged / tAll.sessions : 0, avgRate = tAll.inflow ? tAll.signup / tAll.inflow : 0;
    const row = (cls, label, dot, r, plain = false) => `<tr class="${cls}"><th scope="row"><span class="dot" style="background:${dot}"></span>${label}</th>` +
      `<td>${fmt(r.inflow)}</td><td>${plain ? pct0(r.engaged, r.sessions) : badge(r.sessions ? r.engaged / r.sessions : null, avgEng, pct0(r.engaged, r.sessions), r.inflow)}</td>` +
      `<td>${fmt(r.signup)}</td><td>${plain ? pct(r.signup, r.inflow) : badge(r.inflow ? r.signup / r.inflow : null, avgRate, pct(r.signup, r.inflow), r.inflow)}</td>${mobileCell(r)}</tr>`;
    // 정렬: 기본은 유입 내림차순. 열 제목을 누르면 내림차순 → 오름차순 → 기본(유입 내림차순)
    const ratio = (a, b) => b ? a / b : -1;
    const sortVal = (c, r) => ({ inflow: r.inflow, eng: ratio(r.engaged, r.sessions), signup: r.signup,
      rate: ratio(r.signup, r.inflow), mobile: ratio(r.inflow_mobile, r.inflow_mobile + r.inflow_pc) }[state.sort]);
    const order = list => !state.sort ? list : list.slice().sort((a, b) => {
      const va = sortVal(a.id, a.r), vb = sortVal(b.id, b.r);
      if (va === -1 && vb !== -1) return 1;
      if (vb === -1 && va !== -1) return -1;
      return state.dir === 'desc' ? vb - va : va - vb;
    });
    const ids = [...ADS, 'ai', 'direct', 'organic', 'sns', 'etc'].filter(c => NAMES[c]);
    let body = '';
    for (const x of order(ids.map(c => ({ id: c, r: raw([c]) })))) body += row('', NAMES[x.id], COLORS[x.id], x.r);
    const t = D.landing.totals[m] || {}, dv = D.landing.device[m] || { inflow: {}, signup: {} };
    const mob = o => sum(o) - (o.pc || 0);
    const tot = { inflow: t.inflow || 0, signup: t.signup || 0, sessions: t.sessions || 0, engaged: t.engaged || 0,
      inflow_mobile: mob(dv.inflow), inflow_pc: dv.inflow.pc || 0, signup_mobile: mob(dv.signup), signup_pc: dv.signup.pc || 0 };
    const sh = (key, label, center) => {
      const on = state.sort === key, arrow = on ? (state.dir === 'desc' ? '▼' : '▲') : '↕';
      const aria = on ? (state.dir === 'desc' ? 'descending' : 'ascending') : 'none';
      return `<th scope="col" aria-sort="${aria}"${center ? ' style="text-align:center"' : ''}><button type="button" class="sort${on ? ' on' : ''}" data-sort="${key}">${label} <span class="arr">${arrow}</span></button></th>`;
    };
    const foot = row('', '합계', 'transparent', tot, true).replace('<tr class="">', '<tr>').replace(/<span class="dot"[^>]*><\/span>/, '');
    return `<div class="tw"><table class="t t-eq" style="min-width:700px"><thead><tr><th scope="col">유입 채널</th>${sh('inflow', '유입')}${sh('eng', '참여율')}${sh('signup', '회원가입')}${sh('rate', '회원가입률')}${sh('mobile', '모바일 비중 <span class="mut mw">(유입 → 가입)</span>', true)}</tr></thead>` +
      `<tbody>${body}</tbody><tfoot>${foot}</tfoot></table></div>`;
  }

  // ---------- 그래프: 모바일 vs PC 비중 ----------
  const C_MO = '#F47432', C_PC = '#2B7FE0';
  function deviceShare(dv) {
    const mob = o => sum(o) - (o.pc || 0);
    const bar = (label, m, p) => {
      const t = m + p, mp = t ? Math.round(m / t * 100) : 0, pp = t ? 100 - mp : 0;
      const tip = tipHtml(`${label} ${fmt(t)}명`, [[C_MO, '모바일·태블릿', `${fmt(m)}명 (${mp}%)`], [C_PC, 'PC', `${fmt(p)}명 (${pp}%)`]]);
      const seg = (w, c, txt) => w ? `<div class="ds-seg" style="flex:${w} 1 0;background:${c}">${w >= 6 ? txt : ''}</div>` : '';
      return `<div class="ds-row"><span class="ds-lbl">${label}</span>
        <div class="ds-bar"${tipAttr(tip)}>${t ? seg(mp, C_MO, mp + '%') + seg(pp, C_PC, pp + '%') : '<div class="ds-seg" style="flex:1;background:#F3F7FF"></div>'}</div></div>`;
    };
    return `<div class="ds">${bar('유입', mob(dv.inflow), dv.inflow.pc || 0)}${bar('가입', mob(dv.signup), dv.signup.pc || 0)}</div>`;
  }


  // ---------- 차트: 가입 수단 비중 (콘솔 GA4) ----------
  const METHOD_NAMES = { google: '구글', cafe24: '카페24', naver: '네이버', email: '이메일', nhn: '고도몰', makeshop: '메이크샵', unknown: '미확인' };
  // o: { 수단: 명수 }. 막대 = 비중, 미확인은 맨 아래
  function methodBars(o, color, label) {
    const rows = Object.entries(o || {}).filter(([, n]) => n > 0).sort((a, b) => (a[0] === 'unknown') - (b[0] === 'unknown') || b[1] - a[1]);
    const tot = rows.reduce((a, [, n]) => a + n, 0);
    if (!tot) return `<div class="ms-empty">이 달의 ${label} 데이터가 없어요.</div>`;
    const max = Math.max(...rows.map(([, n]) => n));
    return `<div class="ms">` + rows.map(([k, n]) => {
      const name = METHOD_NAMES[k] || k, p = Math.round(n / tot * 1000) / 10;
      const tip = tipHtml(name, [[color, label, `${fmt(n)}명 (${p}%)`]]);
      return `<div class="ms-row"${tipAttr(tip)}><span class="ms-lbl">${name}</span>
        <div class="ms-track"><div class="ms-bar" style="width:${n / max * 100}%;background:${color}"></div></div>
        <span class="ms-p">${p}%</span><span class="ms-n">${fmt(n)}명</span></div>`;
    }).join('') + `</div>`;
  }

  // ---------- 차트: 요금제 구성 (그 달 가입자의 현재 요금제) ----------
  // plan: { 요금제: 고객 수 } → 100% 가로 막대 한 줄 + 요금제별 명수
  const PLAN_COLORS = { Lite: '#8FB0F3', Basic: '#2B7FE0', Standard: '#1D4ED8', Enterprise: '#0F2E7A', '무료 체험': '#94A3B8' };
  // 커머스 플랫폼 (Metabase 값을 소문자로). 유입 채널의 카페24·Direct와는 다른 값
  const PF_COLORS = { cafe24: COLORS.cafe24, direct: '#64748B', godomall: '#0EA5A4', makeshop: '#7C6FE0', imweb: '#E0609A', colorme: '#5AA9E6', unknown: '#C3C9D2' };
  const PF_NAMES = { cafe24: '카페24', direct: 'direct', godomall: '고도몰', makeshop: '메이크샵', imweb: '아임웹', colorme: '컬러미', unknown: '미확인' };
  const planShare = plan => {
    const ord = Object.keys(PLAN_COLORS), at = k => ord.indexOf(k) + 1 || 99;
    return shareBar(Object.entries(plan).sort((x, y) => at(x[0]) - at(y[0])), PLAN_COLORS);
  };
  const platformShare = o => shareBar(Object.entries(o || {}).sort((x, y) => (x[0] === 'unknown') - (y[0] === 'unknown') || y[1] - x[1]), PF_COLORS, PF_NAMES);
  // entries: [[이름, 고객 수]] 순서대로 100% 막대 한 줄 + 명수
  function shareBar(entries, colors, names = {}) {
    const list = entries.filter(([, n]) => n > 0), tot = list.reduce((a, [, n]) => a + n, 0);
    if (!tot) return '<div class="ms-empty">가입한 고객이 없어요.</div>';
    const seg = list.map(([k, n]) => {
      const p = Math.round(n / tot * 1000) / 10, c = colors[k] || '#8D96A3', tip = tipHtml(names[k] || k, [[c, '가입 고객', `${fmt(n)}명 (${p}%)`]]);
      return `<div class="ds-seg" style="flex:${n} 1 0;background:${c}${p < 8 ? ';padding:0' : ''}"${tipAttr(tip)}>${p >= 8 ? p + '%' : ''}</div>`;
    }).join('');
    const legend = list.map(([k, n]) => `<span><span class="dot" style="background:${colors[k] || '#8D96A3'}"></span>${names[k] || k} <b>${fmt(n)}명</b></span>`).join('');
    return `<div class="ds" style="padding-top:4px"><div class="ds-bar">${seg}</div><div class="legend">${legend}</div></div>`;
  }

  // ---------- 표: 채널별 성과 요약 (유료 전환 탭) ----------
  // ch: data/paid.json의 cohort[월].channel (단계 → 채널 → 고객 수). 유료 전환 = 그 달 가입자 중 지금까지 결제한 사람
  function paidTable({ channel: ch, signup, paid }) {
    const avg = signup ? paid / signup : 0;
    // 아직 결제가 한 건도 없으면 비교할 평균이 없어 회색
    const rate = r => { const t = pct(r.paid, r.signup); return !r.signup ? t : avg ? badge(r.rate, avg, t) : `<span class="bdg b-none">${t}</span>`; };
    const row = (su, pa) => ({ signup: su, paid: pa, rate: su ? pa / su : -1 });
    const ids = [...ADS, 'ai', 'direct', 'organic', 'sns', 'etc'].filter(c => NAMES[c]);
    const list = ids.map(c => ({ id: c, r: row(ch.signup[c] || 0, ch.paid[c] || 0) })).sort((a, b) => {
      const va = a.r[state.psort], vb = b.r[state.psort];
      if ((va < 0) !== (vb < 0)) return va < 0 ? 1 : -1;  // 가입이 없는 채널의 전환율은 항상 맨 아래
      return state.pdir === 'desc' ? vb - va : va - vb;
    });
    const cells = (r, tag) => `<td>${fmt(r.signup)}</td><td>${fmt(r.paid)}</td><td>${tag ? rate(r) : pct(r.paid, r.signup)}</td>`;
    const sh = (key, label) => {
      const on = state.psort === key, arrow = on ? (state.pdir === 'desc' ? '▼' : '▲') : '↕';
      const aria = on ? (state.pdir === 'desc' ? 'descending' : 'ascending') : 'none';
      return `<th scope="col" aria-sort="${aria}"><button type="button" class="sort${on ? ' on' : ''}" data-psort="${key}">${label} <span class="arr">${arrow}</span></button></th>`;
    };
    return `<div class="tw"><table class="t t-eq"><thead><tr><th scope="col">첫 유입 채널</th>${sh('signup', '회원가입')}${sh('paid', '유료 전환')}${sh('rate', '유료 전환율')}</tr></thead>` +
      `<tbody>${list.map(x => `<tr><th scope="row"><span class="dot" style="background:${COLORS[x.id]}"></span>${NAMES[x.id]}</th>${cells(x.r, true)}</tr>`).join('')}</tbody>` +
      `<tfoot><tr><th scope="row">합계</th>${cells(row(signup, paid))}</tr></tfoot></table></div>` +
      `<p class="note">${LEVELS}</p>`;
  }

  // ---------- 차트: 채널별 가입 → 업로드 → 코드 복사 → 카드 등록 → 유료 전환 ----------
  // 채널마다 한 줄. 모든 단계가 같은 눈금(1명 = 같은 높이)이라 줄어드는 만큼 띠가 가늘어진다. 비율은 첫 단계 대비.
  function stepFlow({ channel: ch, signup, paid, steps }) {
    const real = { signup, paid, ...steps };  // 실제 전체 인원 (머리글)
    const ST = [['signup', '가입'], ['upload', '영상 업로드'], ['copy', '코드 복사'], ['card', '카드 등록'], ['paid', '유료 전환']];
    const val = (k, c) => (ch[k] || {})[c] || 0;
    const ids = ORDER.filter(c => val('signup', c)).sort((a, b) => val('signup', b) - val('signup', a));
    const total = sum(ch.signup), X = [128, 306, 484, 662, 840], W = 990, T = 62, nw = 14, gap = 12, unit = 300 / total;
    let y = T, s = '';
    for (const c of ids) {
      const vs = ST.map(([k]) => val(k, c)), lane = Math.max(24, vs[0] * unit), mid = y + lane / 2, col = COLORS[c];
      const tip = tipAttr(tipHtml(NAMES[c], ST.map(([, name], i) => [col, name, `${fmt(vs[i])}명` + (i ? ` (${pct(vs[i], vs[0])})` : '')])));
      s += `<g${tip}><rect x="0" y="${y}" width="${W}" height="${lane}" fill="transparent"/>`;
      s += `<text x="${X[0] - 20}" y="${mid + 5}" text-anchor="end" style="font-size:calc(14px*var(--fz,1))" fill="#111827">${NAMES[c]}</text>`;
      for (let i = 0; i < ST.length - 1; i++) {
        if (!vs[i] && !vs[i + 1]) continue;
        const a = vs[i] * unit / 2, b = vs[i + 1] * unit / 2, x0 = X[i] + nw, x1 = X[i + 1], mx = (x0 + x1) / 2;
        s += `<path d="M${x0},${mid - a} C${mx},${mid - a} ${mx},${mid - b} ${x1},${mid - b} L${x1},${mid + b} C${mx},${mid + b} ${mx},${mid + a} ${x0},${mid + a} Z" fill="${col}" opacity=".25"/>`;
      }
      vs.forEach((n, i) => {
        const hh = n ? Math.max(3, n * unit) : 0;
        if (n) s += `<rect x="${X[i]}" y="${mid - hh / 2}" width="${nw}" height="${hh}" fill="${col}" rx="2"/>`;
        s += `<text class="sf-n" x="${X[i] + nw + 6}" y="${mid + 5}" style="font-size:calc(13px*var(--fz,1))" fill="${n ? '#111827' : '#6B7280'}">${fmt(n)}${i && n ? ` <tspan fill="#4B5563">(${pct(n, vs[0])})</tspan>` : ''}</text>`;
      });
      s += '</g>'; y += lane + gap;
    }
    const head = ST.map(([k, name], i) => `<text x="${X[i]}" y="18" style="font-size:calc(14px*var(--fz,1))" font-weight="700" fill="#3D4654">${name}</text>` +
      `<text x="${X[i]}" y="38" style="font-size:calc(13px*var(--fz,1))" fill="#4B5563">${fmt(real[k])}명${i ? ` (${pct(real[k], signup)})` : ''}</text>`).join('');
    return `<div class="tw"><svg class="sf fit" viewBox="0 0 ${W} ${y}" role="img" aria-label="채널별 가입에서 유료 전환까지 단계별 고객 수">${head}${s}</svg></div>`;
  }

  // ---------- 비용 효율 ----------
  // CAC = 그 달 광고비 ÷ 그 달 가입자 중 유료 전환 수 (Metabase). 집계가 끝난 달만 계산한다.
  // 돌려주는 값: cac(채널) → {v: 금액} 또는 {t: 대신 보여줄 말}, sub: 행 제목 아래 설명
  function cacOf(ms) {
    const done = ms.filter(m => !trial(m).open), sp = spend(done), co = cohortPaid(done);
    const get = (o, c) => c === 'ads' ? adsSum(o) : (o[c] || 0);
    return {
      sub: '유료 전환 1건당 비용' + (done.length && ms.length > 1 ? `<br>(${Number(done[done.length - 1].slice(5))}월 가입 고객까지)` : ''),
      cac: c => {
        if (!P) return { t: NA };
        if (!done.length) return { t: `${trial(ms[0]).label} 집계` };
        const a = get(sp, c), b = get(co.paid, c);
        return a && b ? { v: a / b } : { t: a ? '유료 전환 0명' : '광고비 미입력' };
      },
    };
  }
  // ch가 없으면 CPA 행을, cacMs가 없으면 CAC 행을 뺀다
  function costGrid(ch, sp, cacMs) {
    const cols = ['ads', ...ADS];
    const spOf = c => c === 'ads' ? adsSum(sp) : (sp[c] || 0);
    const suOf = c => c === 'ads' ? adsSum(ch.signup) : (ch.signup[c] || 0);
    const cell = (c, x) => `<p class="v${c === 'ads' ? ' avg' : ''}${x.v ? '' : ' na'}">${x.v ? won(x.v) : x.t}</p>`;
    let s = '<div class="cost"><span></span>' + cols.map(c => `<p class="h"><span class="dot" style="background:${COLORS[c]}"></span>${c === 'ads' ? 'Ads 평균' : NAMES[c]}</p>`).join('');
    if (ch) s += '<div class="rh"><b>CPA</b><p class="sub" style="font-size:12px">가입 1건당 비용</p></div>' +
      cols.map(c => { const a = spOf(c), b = suOf(c); return cell(c, a && b ? { v: a / b } : { t: a ? '가입 0건' : '광고비 미입력' }); }).join('');
    if (cacMs) { const k = cacOf(cacMs); s += `<div class="rh"><b>CAC</b><p class="sub" style="font-size:12px">${k.sub}</p></div>` + cols.map(c => cell(c, k.cac(c))).join(''); }
    s += '<p class="sub rh">광고비</p>' + cols.map(c => `<p class="s">${man(spOf(c))}</p>`).join('') + '</div>';
    return s;
  }

  // ---------- 페이지: 개요 ----------
  function pageOverview() {
    const OM = PRE.concat(MONTHS), ms = PRE.concat(AVAIL), t = totals(ms), ch = landingCh(ms), sp = spend(ms);
    const chLegend = `<div class="legend" style="margin-bottom:24px">${ORDER.map(c => `<span><span class="dot" style="background:${COLORS[c]}"></span>${NAMES[c]}</span>`).join('')}</div>`;
    // 카드는 시작일부터 지금까지의 누적: 결제한 총 건수, 결제 ÷ 가입
    const paid = P ? ms.reduce((n, m) => n + ((P.months[m] || {}).paid || 0), 0) : null;
    let h = '<div class="kpis">' + kpiSrc('총 유입', 'GA4', fmt(t.inflow) + '명') +
      signupCards(ms, t) +
      kpiSrc('유료 전환', 'Metabase', paid == null ? NA : fmt(paid) + '건') + kpiSrc('유료 전환율', 'Metabase', paid == null ? NA : pct(paid, mbSignup(ms), 2)) + '</div>';

    const labels = OM.map(mLabel), has = OM.map(m => ms.includes(m));
    const bars = OM.map(m => (D.landing.totals[m] || {}).inflow || 0), line = OM.map((m, i) => has[i] ? (D.landing.totals[m] || {}).signup || 0 : null);
    const tips = OM.map((m, i) => has[i] ? tipHtml(fLabel(m), [[C_IN, '유입', fmt(bars[i]) + '명'], [C_SU, '회원가입', fmt(line[i]) + '명'], [null, '회원가입률', pct(line[i], bars[i], 2)]]) : null);
    h += `<section><div class="grid2">
      <div class="card"><div class="card-h"><div class="l"><h3>월별 유입·회원가입 추이</h3></div>
        <div class="legend"><span><span class="dot" style="background:${C_IN}"></span>유입</span><span><span class="ln" style="border-color:${C_SU}"></span>회원가입</span></div></div>
        ${comboChart({ labels, bars, line, muted: has.map(x => !x), tips, leftTitle: '유입 (명)', rightTitle: '회원가입 (명)', barColor: C_IN, lineColor: C_SU, aria: '월별 유입과 회원가입' })}</div>
      <div class="card"><div class="card-h"><div class="l"><h3>월별 유료 전환 추이</h3></div>
        <div class="legend"><span><span class="dot" style="background:${C_NEW}"></span>유료 전환</span><span><span class="dot" style="background:${C_CHURN}"></span>해지</span><span><span class="ln" style="border-color:${C_CUM}"></span>누적 유료 고객</span><span><span class="ln lnd" style="border-color:${C_CUM}"></span>누적 목표</span></div></div>
        ${paidTrend()}</div>
    </div></section>`;

    const flowMs = state.flow === 'all' || !ms.includes(state.flow) ? ms : [state.flow];
    const opts = `<option value="all"${flowMs === ms ? ' selected' : ''}>누적</option>` +
      OM.map(m => `<option value="${m}"${flowMs !== ms && state.flow === m ? ' selected' : ''}${ms.includes(m) ? '' : ' disabled'}>${fLabel(m)}</option>`).join('');
    h += `<section><div class="card"><div class="card-h"><div class="l"><h3>채널별 유입 → 가입 → 유료 전환 흐름</h3></div>
      <div class="r"><p class="flow-note">${flowMs === ms ? `<b>누적 가입 고객</b> 기준입니다. ${mLabel(ms[ms.length - 1])} 가입 고객의 유료 전환은 집계 중입니다.` : basisNote(flowMs[0])}</p>
      <select class="dd" data-flow-select aria-label="기간 선택">${opts}</select></div></div>
      ${flow3(landingCh(flowMs), totals(flowMs), cohortPaid(flowMs))}${cafe24App(flowMs)}</div></section>`;

    h += `<section><div class="grid2">
      <div class="card"><div class="card-h"><div class="l"><h3>회원가입 채널 구성비</h3></div></div>
        ${chLegend}${mixChart('signup')}</div>
      <div class="card"><div class="card-h"><div class="l"><h3>유료 전환 채널 구성비</h3></div>
        <p class="flow-note">해당 월 <b>가입 고객 중 유료 전환한 고객</b>의 첫 유입 채널 비중입니다.</p></div>
        ${P ? chLegend + mixChart('paid') : placeholder('유료 전환 채널 구성비')}</div>
    </div></section>`;

    h += `<section><div class="card"><div class="card-h"><div class="l"><h3>유료 채널별 효율</h3><span class="tag">평균</span></div></div>${costGrid(ch, sp, ms)}</div></section>`;
    return h;
  }

  // ---------- 페이지: 회원가입 ----------
  function pageSignup() {
    const m = state.month, ms = [m], t = totals(ms), ch = landingCh(ms), dv = landingDev(ms), sp = spend(ms);
    let h = monthPills();
    h += '<div class="kpis">' + kpiSrc('총 유입', 'GA4', fmt(t.inflow) + '명') + signupCards(ms, t) + '</div>';

    // 일별
    const [yy, mm] = m.split('-').map(Number), days = new Date(yy, mm, 0).getDate();
    const labels = [], bars = [], line = [], muted = [], shade = [], tips = [];
    let today = null;
    for (let d = 1; d <= days; d++) {
      const key = `${m}-${String(d).padStart(2, '0')}`, x = D.landing.daily[key], wd = new Date(yy, mm - 1, d).getDay();
      labels.push(String(d)); shade.push(wd === 0 || wd === 6);
      bars.push(x ? x.inflow : 0); line.push(x ? x.signup : null); muted.push(!x);
      tips.push(x ? tipHtml(`${mm}/${d} (${'일월화수목금토'[wd]})`, [[C_IN, '유입', fmt(x.inflow) + '명'], [C_SU, '회원가입', fmt(x.signup) + '명'], [null, '가입률', pct(x.signup, x.inflow, 1)]]) : null);
      if (key === D.period.end && d < days) today = d;
    }
    h += `<section><div class="card"><div class="card-h"><div class="l"><h3>일별 유입 · 가입 추이</h3></div>
      <div class="legend"><span><span class="dot" style="background:${C_IN}"></span>유입</span><span><span class="ln" style="border-color:${C_SU}"></span>회원가입</span><span><span class="dot" style="background:#DCE6F8"></span>주말</span></div></div>
      ${comboChart({ labels, bars, line, muted, shade, tips, today, todayLabel: '어제까지', leftTitle: '유입 (명)', rightTitle: '회원가입 (명)', barColor: C_IN, lineColor: C_SU, aria: `${mm}월 일별 유입과 회원가입` })}</div></section>`;

    h += `<section>
      <div class="card"><div class="card-h"><div class="l"><h3>채널별 성과 요약</h3></div></div>${channelDetailTable(m)}
        <p class="note">* 참여율 = 참여 세션 ÷ 전체 세션 (참여 세션은 10초 넘게 머물렀거나, 2페이지 이상 봤거나, 가입 같은 주요 행동을 한 방문)</p><p class="note" style="margin-top:8px">${LEVELS}</p></div>
      <div class="grid-flow">
        <div class="card"><div class="card-h"><div class="l"><h3>채널 별 유입 → 가입 흐름</h3></div></div><div class="tw">${flowChart(ch, t)}</div>${cafe24App(ms)}</div>
        <div class="col-stack">
          <div class="card"><div class="card-h"><div class="l"><h3>기기별 비중</h3></div><div class="legend"><span><span class="dot" style="background:${C_MO}"></span>모바일·태블릿</span><span><span class="dot" style="background:${C_PC}"></span>PC</span></div></div>${deviceShare(dv)}</div>
          <div class="card"><div class="card-h"><div class="l"><h3>가입 수단 비중</h3></div></div>${methodBars((D.signup_methods || {})[m], C_SU, '가입')}</div>
        </div>
      </div>
    </section>`;

    h += `<section><div class="card"><div class="card-h"><div class="l"><h3>유료 채널별 비용 효율</h3></div></div>${costGrid(ch, sp)}</div></section>`;
    return h;
  }

  // ---------- 페이지: 유료 전환 ----------
  function pagePaid() {
    const m = state.month, [yy, mm] = m.split('-').map(Number);
    let h = monthPills(basisNote(m));
    const co = P && P.cohort[m], su = co ? co.signup : 0, pa = co ? co.paid : 0;
    // 누적: 해지 파일이 있으면 계산값, 없으면 마지막으로 확인된 공식 수치
    const known = P && P.cum_paid != null, cum = known ? P.cum_paid : D.config.paid_baseline;
    h += '<div class="kpis">' + kpiSrc('회원가입', 'Metabase', P ? fmt(su) + '명' : NA) + kpiSrc('유료 전환', 'Metabase', P ? fmt(pa) + '명' : NA) +
      kpiSrc('유료 전환율', 'Metabase', P ? pct(pa, su) : NA) +
      kpiSrc('누적 유료 고객', 'Metabase', fmt(cum) + '명') +
      kpiSrc('목표 대비 달성률', 'Metabase', pct(cum, D.config.paid_target), `연 목표 누적 ${fmt(D.config.paid_target)}명`) + '</div>';

    const byCh = (draw, name) => su ? draw(co) : P ? '<div class="ph">이 달에는 가입자가 없어요</div>' : placeholder(name);
    const byCo = (draw, name) => P ? su ? draw() : '<div class="ms-empty">이 달에는 가입자가 없어요</div>' : placeholder(name);
    h += `<section>
      <div class="card"><div class="card-h"><div class="l"><h3>채널별 성과 요약</h3></div></div>${byCh(paidTable, '채널별 유료 전환')}</div>
      <div class="card"><div class="card-h"><div class="l"><h3>채널 별 가입 → 유료 전환 흐름</h3></div></div>${byCh(stepFlow, '채널별 가입 → 유료 전환 흐름')}</div>
      <div class="grid-2">
        <div class="col-stack">
          <div class="card"><div class="card-h"><div class="l"><h3>요금제 구성</h3></div></div>${byCo(() => planShare(co.plan), '요금제 구성')}</div>
          <div class="card"><div class="card-h"><div class="l"><h3>커머스 플랫폼 구성</h3></div></div>${byCo(() => platformShare(co.platform), '커머스 플랫폼 구성')}</div>
        </div>
        <div class="card"><div class="card-h"><div class="l"><h3>가입 수단 비중</h3></div></div>${byCo(() => methodBars(co.method, C_SU, '가입'), '가입 수단 비중')}</div>
      </div></section>`;
    h += `<section><div class="card"><div class="card-h"><div class="l"><h3>유료 채널별 CAC</h3></div></div>${costGrid(null, spend([m]), [m])}</div></section>`;
    return h;
  }

  // ---------- 렌더 & 이벤트 ----------
  function render() {
    document.querySelectorAll('.tab').forEach(a => {
      const on = a.dataset.page === state.page;
      a.classList.toggle('on', on);
      on ? a.setAttribute('aria-current', 'page') : a.removeAttribute('aria-current');
    });
    $('#app').innerHTML = state.page === 'signup' ? pageSignup() : state.page === 'paid' ? pagePaid() : pageOverview();
    fitText();
    const mt = $('.mt.on');  // 좁은 화면에서는 고른 달이 보이도록 월 탭을 옆으로 밀어 둠
    if (mt) mt.parentNode.scrollLeft = mt.offsetLeft - mt.parentNode.offsetLeft - (mt.parentNode.clientWidth - mt.offsetWidth) / 2;
  }

  // 흐름 차트 글자: 차트가 늘어나거나 줄어도 화면에서 같은 크기(이름 14px, 숫자 13px)로 보이게 배율을 되돌림
  function fitText() {
    document.querySelectorAll('svg.fit').forEach(el => {
      const k = el.getBoundingClientRect().width / el.viewBox.baseVal.width;
      if (k) el.style.setProperty('--fz', Math.min(1.31, 1 / k).toFixed(4));
    });
  }

  function bind() {
    window.addEventListener('resize', fitText);
    window.addEventListener('hashchange', () => { state.page = (location.hash || '#overview').slice(1); state.flow = 'all'; render(); window.scrollTo(0, 0); });  // 탭을 옮기면 흐름 차트는 다시 '누적'
    document.addEventListener('click', e => {
      const b = e.target.closest('button');
      if (!b || b.disabled) return;
      if (b.dataset.month) { state.month = b.dataset.month; render(); }
      if (b.dataset.flow) { state.flow = b.dataset.flow; render(); }
      if (b.dataset.psort) {
        const k = b.dataset.psort;
        if (state.psort !== k) { state.psort = k; state.pdir = 'desc'; }
        else if (state.pdir === 'desc') state.pdir = 'asc';
        else { state.psort = 'signup'; state.pdir = 'desc'; }
        const y = window.scrollY; render(); window.scrollTo(0, y);
      }
      if (b.dataset.sort) {
        const k = b.dataset.sort;
        if (state.sort !== k) { state.sort = k; state.dir = 'desc'; }
        else if (state.dir === 'desc') state.dir = 'asc';
        else { state.sort = 'inflow'; state.dir = 'desc'; }
        const y = window.scrollY; render(); window.scrollTo(0, y);
      }
    });
    document.addEventListener('change', e => {
      if (e.target.matches('[data-flow-select]')) { state.flow = e.target.value; const y = window.scrollY; render(); window.scrollTo(0, y); }
    });
    // 상단 바 높이가 바뀌면(좁은 창에서 두 줄) 고정된 월 탭 위치도 맞춤
    const top = document.querySelector('.top');
    new ResizeObserver(() => document.documentElement.style.setProperty('--top-h', top.offsetHeight + 'px')).observe(top);
    const tip = $('#tip');
    window.addEventListener('scroll', () => { tip.style.display = 'none'; }, { passive: true });
    document.addEventListener('mousemove', e => {
      const el = e.target.closest && e.target.closest('[data-tip]');
      if (!el) { tip.style.display = 'none'; return; }
      tip.innerHTML = el.getAttribute('data-tip');
      tip.style.display = 'block';
      const w = tip.offsetWidth, h = tip.offsetHeight;
      let x = e.clientX + 14, y = e.clientY + 14;
      if (x + w > innerWidth - 8) x = e.clientX - w - 14;
      if (y + h > innerHeight - 8) y = e.clientY - h - 14;
      tip.style.left = x + 'px'; tip.style.top = y + 'px';
    });
  }

  Promise.all([fetch('data/data.json', { cache: 'no-store' }).then(r => r.json()),
    fetch('data/paid.json', { cache: 'no-store' }).then(r => r.ok ? r.json() : null).catch(() => null)]).then(([data, paid]) => {
    D = data; P = paid;
    NAMES = Object.fromEntries(D.channels.map(c => [c.id, c.name]));
    ADS = D.ads_members;
    ORDER = D.channels.map(c => c.id);
    YEAR = D.config.year;
    MONTHS = Array.from({ length: 12 }, (_, i) => `${YEAR}-${String(i + 1).padStart(2, '0')}`);
    AVAIL = Object.keys(D.landing.totals).filter(m => MONTHS.includes(m)).sort();
    PRE = Object.keys(D.landing.totals).filter(m => m < MONTHS[0]).sort();  // 연도 시작 전 달 (예: 2026-12)
    state.month = AVAIL[AVAIL.length - 1] || PRE[PRE.length - 1] || MONTHS[0];
    state.page = (location.hash || '#overview').slice(1);
    const upTo = d => `${Number(d.slice(5, 7))}/${Number(d.slice(8, 10))}`;  // 갱신한 때가 아니라 데이터가 들어 있는 마지막 날
    $('#updated').textContent = `데이터 기준일: GA4 ${upTo(D.period.end)}` + (P ? ` · Metabase ${upTo(P.source.signup_to)}` : '');
    bind(); render();
  }).catch(err => {
    $('#app').innerHTML = `<div class="card"><b>데이터를 불러오지 못했어요.</b><p class="sub">${esc(err)}</p></div>`;
  });
})();
