import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { REPO_URL, withBase } from '../site-config.mjs';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const SITE_DIR = path.resolve(__dirname, '..');
const DOCS_SOURCE_DIR = path.resolve(SITE_DIR, '..', 'docs');
const DOCS_TARGET_DIR = path.resolve(SITE_DIR, 'src', 'content', 'docs');

// Explicit mapping from repo ../docs/<FILE>.md to Starlight content slugs.
// Keeping docs/*.md as plain GitHub-flavored Markdown means editors, GitHub browsing,
// and LLM/agent workflows stay simple while the website stays automatically in sync.
const DOC_ROUTES = {
	'GETTING_STARTED.md': {
		slug: 'guides/getting-started',
		title: 'Getting Started',
		description: 'Build TBR, start a server on the DHT, and run your first encrypted backup.',
	},
	'SECURITY_MODEL.md': {
		slug: 'guides/security-model',
		title: 'Security Model & Key Hierarchy',
		description: 'Zero-knowledge boundaries, hierarchical group/host keys, deduplication tradeoffs, and ransomware protections.',
	},
	'BENCHMARKS.md': {
		slug: 'guides/benchmarks',
		title: 'Client Crypto Benchmarks',
		description: 'Zero-I/O crypto pipeline scaling up to 12.19 GiB/s (102.27 Gbps) on 16 Zen 5 cores.',
	},
	'CLIENT_DISASTER_RECOVERY.md': {
		slug: 'recovery/client',
		title: 'Client Disaster Recovery',
		description: 'Recover your manifest and files onto a fresh machine with only your 24-word recovery phrase.',
	},
	'SERVER_DISASTER_RECOVERY.md': {
		slug: 'recovery/server',
		title: 'Server Disaster Recovery',
		description: 'Rebuild a destroyed TBR server from scratch using its 24-word mnemonic and surviving swarm peers.',
	},
	'CLIENT_COMMANDS.md': {
		slug: 'reference/client-commands',
		title: 'Client Commands',
		description: 'Full CLI reference for client backups, restores, host provisioning, and server administration.',
	},
	'CLIENT_CONFIG.md': {
		slug: 'reference/client-config',
		title: 'Client Configuration',
		description: 'Reference for client.yaml fields, host keys, deduplication keys, and pipeline tuning.',
	},
	'SERVER_CONFIG.md': {
		slug: 'reference/server-config',
		title: 'Server Configuration',
		description: 'Reference for server.yaml fields, erasure coding, retention, append-only mode, and 100GbE tuning.',
	},
	'UPLOAD_PIPELINE.md': {
		slug: 'architecture/upload-pipeline',
		title: 'Client Upload Pipeline',
		description: 'Multi-stage Go channel pipeline for crawling, convergent encryption, and batched streaming uploads.',
	},
	'P2P_TRANSFERS.md': {
		slug: 'architecture/p2p-transfers',
		title: 'P2P Transfer Pipeline',
		description: 'Dual-plane Cap’n Proto control and raw streaming data architecture for zero-GC-spike transfers.',
	},
	'DHT_ADOPTION.md': {
		slug: 'architecture/dht-adoption',
		title: 'DHT Discovery & Adoption',
		description: 'Automated Kademlia DHT discovery, 3-stage randomized challenge adoption, and graduated trust tiers.',
	},
	'SECURITY_PQC_ROADMAP.md': {
		slug: 'architecture/pqc-roadmap',
		title: 'Post-Quantum & Crypto Roadmap',
		description: 'CNSA 2.0 / PQ-TLS 1.3 (ML-DSA-87 + SecP384r1MLKEM1024) hardening tracker and architecture.',
	},
	'ORG_MEMBERSHIP_CERTIFICATES.md': {
		slug: 'architecture/org-certificates',
		title: 'Org Membership Certificates',
		description: 'Proposed design for private institutional swarms with zero-knowledge guarantees.',
	},
	'SWARM_TESTING.md': {
		slug: 'testing/swarm-testing',
		title: 'Multi-Node Swarm Testing',
		description: 'Config-driven multi-node test runner and live terminal dashboard for swarm scenarios.',
	},
	'TESTING.md': {
		slug: 'testing/integration-testing',
		title: 'Integration Testing',
		description: 'Running Go unit and end-to-end integration tests across the client and server.',
	},
};

const GENERATED_DIRS = ['guides', 'recovery', 'reference', 'architecture', 'testing'];

// Internal planning docs in ../docs/ that should stay out of the public website.
const IGNORED_DOCS = new Set(['show-hn.md']);

function toFallbackSlug(filename) {
	const stem = filename.replace(/\.md$/i, '').toLowerCase().replace(/[^a-z0-9]+/g, '-').replace(/^-|-$/g, '');
	return `guides/${stem}`;
}

function extractTitle(markdown, fallbackName) {
	const match = markdown.match(/^#\s+(.+)$/m);
	if (match) {
		return match[1].trim().replace(/`/g, '');
	}
	return fallbackName.replace(/\.md$/i, '').replace(/[_-]+/g, ' ');
}

function extractDescription(markdown) {
	const lines = markdown.split(/\r?\n/);
	let inCode = false;
	for (const raw of lines) {
		const line = raw.trim();
		if (line.startsWith('```')) {
			inCode = !inCode;
			continue;
		}
		if (inCode || !line || line.startsWith('#') || line.startsWith('---') || line.startsWith('|') || line.startsWith('>')) {
			continue;
		}
		const clean = line
			.replace(/\[([^\]]+)\]\([^)]+\)/g, '$1')
			.replace(/[*_`]/g, '')
			.trim();
		if (clean.length > 20) {
			return clean.length > 160 ? `${clean.slice(0, 157)}...` : clean;
		}
	}
	return 'Troc Backup (TBR) documentation.';
}

function stripLeadingH1(markdown) {
	return markdown.replace(/^\s*#\s+[^\r\n]+\r?\n+/, '');
}

function yamlEscape(value) {
	return JSON.stringify(String(value));
}

function rewriteInternalLinks(markdown, routeLookup) {
	// Rewrite links like [Label](CLIENT_COMMANDS.md) or [Label](./CLIENT_COMMANDS.md#section)
	// while leaving external URLs and code fences untouched.
	const lines = markdown.split(/\r?\n/);
	let inCodeFence = false;
	const out = lines.map((line) => {
		if (/^\s*```/.test(line)) {
			inCodeFence = !inCodeFence;
			return line;
		}
		if (inCodeFence) return line;

		return line.replace(/\]\((?:\.\/)?([A-Za-z0-9_.-]+\.md)(#[^)]+)?\)/g, (full, file, anchor = '') => {
			const route = routeLookup.get(file);
			if (!route) return full;
			return `](${withBase(`/${route.slug}/`)}${anchor})`;
		});
	});
	return out.join('\n');
}

function main() {
	if (!fs.existsSync(DOCS_SOURCE_DIR)) {
		console.error(`Source docs directory not found: ${DOCS_SOURCE_DIR}`);
		process.exit(1);
	}

	// Clean previously generated directories (leaving hand-authored index.mdx untouched).
	for (const dir of GENERATED_DIRS) {
		fs.rmSync(path.join(DOCS_TARGET_DIR, dir), { recursive: true, force: true });
	}

	const sourceFiles = fs
		.readdirSync(DOCS_SOURCE_DIR)
		.filter((name) => name.endsWith('.md') && !name.startsWith('.') && !IGNORED_DOCS.has(name))
		.sort();

	// Build full route lookup first (including any newly added unmapped docs).
	const routeLookup = new Map();
	for (const filename of sourceFiles) {
		const mapped = DOC_ROUTES[filename];
		if (mapped) {
			routeLookup.set(filename, mapped);
		} else {
			routeLookup.set(filename, {
				slug: toFallbackSlug(filename),
			});
		}
	}

	let syncedCount = 0;
	for (const filename of sourceFiles) {
		const srcPath = path.join(DOCS_SOURCE_DIR, filename);
		const raw = fs.readFileSync(srcPath, 'utf8');
		const route = routeLookup.get(filename);

		const title = route.title || extractTitle(raw, filename);
		const description = route.description || extractDescription(raw);
		const editUrl = `${REPO_URL}/edit/main/docs/${filename}`;

		const body = rewriteInternalLinks(stripLeadingH1(raw), routeLookup);
		const frontmatter = [
			'---',
			`title: ${yamlEscape(title)}`,
			`description: ${yamlEscape(description)}`,
			`editUrl: ${yamlEscape(editUrl)}`,
			'---',
			'',
		].join('\n');

		const targetPath = path.join(DOCS_TARGET_DIR, `${route.slug}.md`);
		fs.mkdirSync(path.dirname(targetPath), { recursive: true });
		fs.writeFileSync(targetPath, `${frontmatter}${body}`, 'utf8');
		syncedCount++;
	}

	console.log(`Synced ${syncedCount} Markdown docs from ../docs/ into src/content/docs/`);
}

main();
