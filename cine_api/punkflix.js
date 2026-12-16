// punkflix.js — direct fallback stream resolver via punkflix.net (HLS + VTT subtitles)
// Usage:
//   node cine_api/punkflix.js movie <tmdbId>
//   node cine_api/punkflix.js tv <tmdbId> <season> <episode>
'use strict';

const BASE = 'https://punkflix.net';
const TMDB_KEY = process.env.TMDB_API_KEY || '8265bd1679663a7ea12ac168da84d2e8';
const PUNKFLIX_HEADERS = {
    'Origin': 'https://player.vidqueen.st',
    'Referer': 'https://player.vidqueen.st/',
    'User-Agent': 'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/145.0.0.0 Safari/537.36',
    'Accept': '*/*',
};

function isPunkflixHost(urlOrHost) {
    try {
        const h = /^https?:\/\//i.test(String(urlOrHost || ''))
            ? new URL(urlOrHost).hostname
            : String(urlOrHost || '');
        return /(^|\.)punkflix\.net$/i.test(h);
    } catch {
        return false;
    }
}

function parseMaxRes(quality) {
    const res = String((quality && quality.resolution) || '');
    const m = res.match(/^(\d+)x(\d+)$/);
    if (!m) return 0;
    const w = parseInt(m[1], 10);
    const h = parseInt(m[2], 10);
    if (w >= 3800 || h >= 2100) return 2160;
    if (w >= 1900 || h >= 1000) return 1080;
    if (w >= 1200 || h >= 700) return 720;
    return h || 0;
}

const LANG_MAP = {
    eng: 'en', hin: 'hi', spa: 'es', fre: 'fr', fra: 'fr', ger: 'de', deu: 'de',
    ita: 'it', por: 'pt', rus: 'ru', jpn: 'ja', kor: 'ko', chi: 'zh', zho: 'zh',
    ara: 'ar', tur: 'tr', dut: 'nl', nld: 'nl', pol: 'pl', swe: 'sv', nor: 'no',
    dan: 'da', fin: 'fi', cze: 'cs', ces: 'cs', hun: 'hu', gre: 'el', ell: 'el',
    rum: 'ro', ron: 'ro', heb: 'he', tha: 'th', vie: 'vi', ind: 'id', may: 'ms',
    msa: 'ms', ukr: 'uk', bul: 'bg', hrv: 'hr', srp: 'sr', slk: 'sk', slv: 'sl',
};

function normLang(raw) {
    const c = String(raw || '').trim().toLowerCase();
    if (!c) return 'und';
    return LANG_MAP[c] || c;
}

function langDisplay(sub) {
    const code = normLang(sub && (sub.language || sub.lang));
    let name = '';
    try {
        if (code && code !== 'und' && typeof Intl !== 'undefined' && Intl.DisplayNames) {
            name = new Intl.DisplayNames(['en'], { type: 'language' }).of(code) || '';
        }
    } catch {}
    if (!name || name === code) name = code === 'und' ? 'Subtitle' : code.toUpperCase();
    const title = String((sub && sub.title) || '').trim();
    const looksLikeDomain = /\.[a-z]{2,4}$/i.test(title) || /https?:\/\//i.test(title);
    if (title && !looksLikeDomain && title.toLowerCase() !== name.toLowerCase()) {
        return `${name} (${title.slice(0, 28)})`;
    }
    if (/forced/i.test(String((sub && sub.url) || ''))) return `${name} (Forced)`;
    return name;
}

async function fetchTmdbRuntime(isTv, id, season, episode) {
    try {
        const u = isTv
            ? `https://api.themoviedb.org/3/tv/${id}/season/${season}/episode/${episode}?api_key=${TMDB_KEY}`
            : `https://api.themoviedb.org/3/movie/${id}?api_key=${TMDB_KEY}`;
        const r = await fetch(u, { signal: AbortSignal.timeout(4000) });
        if (!r.ok) return 0;
        const j = await r.json();
        return Number(j && j.runtime) || 0;
    } catch {
        return 0;
    }
}

async function resolve(type, ctx) {
    const isTv = type === 'tv';
    const id = parseInt(ctx && ctx.tmdbId, 10);
    if (!Number.isInteger(id) || id < 1) throw new Error('Invalid tmdbId for punkflix');
    const season = isTv ? (parseInt(ctx.season, 10) || 1) : 0;
    const episode = isTv ? (parseInt(ctx.episode, 10) || 1) : 0;
    const key = isTv ? `tv/${id}/${season}/${episode}` : `movie/${id}`;
    const url = `${BASE}/${key}.json`;

    const [res, tmdbMin] = await Promise.all([
        fetch(url, {
            headers: Object.assign({}, PUNKFLIX_HEADERS, { Accept: 'application/json' }),
            signal: AbortSignal.timeout(10000),
        }),
        fetchTmdbRuntime(isTv, id, season, episode),
    ]);
    if (!res.ok) {
        throw new Error(`No source found on punkflix (HTTP ${res.status})`);
    }
    let data;
    try {
        data = await res.json();
    } catch {
        throw new Error('Invalid JSON from punkflix');
    }
    const stream = data && data.stream;
    const hlsUrl = stream && (stream.hls || stream.original);
    if (typeof hlsUrl !== 'string' || !/^https:\/\//i.test(hlsUrl) || !/\.m3u8(\?|$)/i.test(hlsUrl)) {
        throw new Error('No HLS stream on punkflix');
    }

    // Guard against mis-indexed titles (e.g. punkflix mapping a wrong show to a TMDB ID).
    const pfMin = data && data.duration_ms ? Math.round(data.duration_ms / 60000) : 0;
    if (tmdbMin >= 20 && pfMin >= 10) {
        const diffMin = Math.abs(pfMin - tmdbMin);
        const diffRatio = diffMin / tmdbMin;
        if (diffMin > 15 && diffRatio > 0.25) {
            throw new Error(`No source found on punkflix (runtime mismatch: ${pfMin}m vs TMDB ${tmdbMin}m)`);
        }
    }

    const captions = [];
    for (const sub of Array.isArray(data.subtitles) ? data.subtitles : []) {
        if (!sub || typeof sub.url !== 'string' || !/^https:\/\//i.test(sub.url)) continue;
        captions.push({
            language: normLang(sub.language || sub.lang),
            url: sub.url,
            type: 'vtt',
            display: langDisplay(sub),
        });
    }

    return {
        url: hlsUrl,
        sourceType: 'hls',
        maxRes: parseMaxRes(data.quality),
        codec: String((data.quality && data.quality.video_codec) || '').toLowerCase(),
        captions,
        provider: 'Punkflix',
        providers: [{ name: 'Punkflix', status: 'ok' }],
    };
}

async function main() {
    const [type, id, season, episode] = process.argv.slice(2);
    if (!type || !id) {
        console.log('Usage: node cine_api/punkflix.js movie <tmdbId>');
        console.log('       node cine_api/punkflix.js tv <tmdbId> <season> <episode>');
        process.exit(1);
    }
    const ctx = { tmdbId: id, season, episode };
    const info = await resolve(type, ctx);
    console.log(JSON.stringify(info, null, 2));
}

if (require.main === module) {
    main().catch((e) => { console.error(e.message); process.exit(1); });
}

module.exports = { resolve, isPunkflixHost, PUNKFLIX_HEADERS };
