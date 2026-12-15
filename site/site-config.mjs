// Shared URL/base configuration used by both astro.config.mjs and scripts/sync-docs.mjs
// so internal links always match the deployment target.
//
// Defaults:
// - Local dev & Linode/NGINX builds: base = '/'
// - GitHub Actions (GitHub Pages project site): base = '/troc-backup'
// - Custom domain: set SITE_URL="https://yourdomain.com" and SITE_BASE="/"

export const REPO_URL = 'https://github.com/spikebike/troc-backup';

export const SITE_URL = process.env.SITE_URL || 'https://spikebike.github.io';

export const SITE_BASE = normalizeBase(
	process.env.SITE_BASE ?? (process.env.GITHUB_ACTIONS === 'true' ? '/troc-backup' : '/')
);

export function normalizeBase(raw) {
	if (!raw || raw === '/') return '/';
	const withLeading = raw.startsWith('/') ? raw : `/${raw}`;
	return withLeading.endsWith('/') ? withLeading.slice(0, -1) : withLeading;
}

export function withBase(pathname) {
	const cleanPath = pathname.startsWith('/') ? pathname : `/${pathname}`;
	if (SITE_BASE === '/') return cleanPath;
	return `${SITE_BASE}${cleanPath}`;
}
