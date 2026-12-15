# Agent Notes for `site/`

- **Source of truth for docs:** All documentation pages live as plain GitHub-flavored Markdown in `../docs/*.md`. **Edit files in `../docs/`, never the generated copies in `src/content/docs/{guides,recovery,reference,architecture,testing}/`.**
- **Syncing docs:** `npm run sync-docs` (also runs automatically in `predev` and `prebuild`) copies `../docs/*.md` into `src/content/docs/`, adds Starlight frontmatter + GitHub `editUrl`, and rewrites internal `.md` links using `site-config.mjs`.
- **Adding a new doc page:** Create the `.md` file in `../docs/`, add its route entry to `DOC_ROUTES` in `scripts/sync-docs.mjs`, and add its sidebar entry in `astro.config.mjs`.
- **Landing page:** Hand-authored at `src/content/docs/index.mdx` with custom CSS in `src/styles/custom.css`. Use relative links (`./guides/...`) inside `index.mdx` so it works identically at `/` and `/troc-backup/`.
- **Build & preview:**
  - Local / Linode NGINX build (`base = '/'`): `npm run build`
  - GitHub Pages build (`base = '/troc-backup'`): `GITHUB_ACTIONS=true npm run build`
  - Local dev server: `npm run dev`
