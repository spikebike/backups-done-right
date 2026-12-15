# Troc Backup Website (`site/`)

Static documentation and landing website for **Troc Backup (TBR)**, built with [Astro](https://astro.build) + [Starlight](https://starlight.astro.build).

## How Docs Stay in Sync

All technical documentation continues to live as plain GitHub-flavored Markdown in [`../docs/`](../docs/). Before `dev` or `build`, [`scripts/sync-docs.mjs`](scripts/sync-docs.mjs) automatically syncs `../docs/*.md` into `src/content/docs/`, adds Starlight frontmatter and "Edit page" links pointing back to `docs/`, and rewrites internal `.md` links to match the site's base URL.

The custom landing page lives at [`src/content/docs/index.mdx`](src/content/docs/index.mdx).

## Local Development & Preview

```bash
cd site
npm install
npm run dev
```

Open `http://localhost:4321/` to preview the live site with hot reload.

> **Tip:** If you edit a file in `../docs/` while `npm run dev` is running, run `npm run sync-docs` in another terminal to refresh the synced copy immediately.

## Production Build

### GitHub Pages (automatic via `.github/workflows/pages.yml`)
1. In your GitHub repo go to **Settings → Pages**.
2. Under **Build and deployment → Source**, choose **GitHub Actions**.
3. Push to `main` (or manually trigger **Actions → Deploy TBR Website to GitHub Pages**).

Your site will publish at `https://spikebike.github.io/troc-backup/`.

### Linode + NGINX (or Custom Domain)
Build with root base URL (the default outside GitHub Actions):

```bash
cd site
SITE_URL="https://yourdomain.example" SITE_BASE="/" npm run build
rsync -avz --delete dist/ user@your-linode:/var/www/tbr/
```

The output in `site/dist/` is 100% static HTML, CSS, JS, and Pagefind search indexes — no Node.js runtime is needed on your server.
