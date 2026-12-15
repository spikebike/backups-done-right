// @ts-check
import { defineConfig } from 'astro/config';
import starlight from '@astrojs/starlight';
import { REPO_URL, SITE_BASE, SITE_URL } from './site-config.mjs';

// https://astro.build/config
export default defineConfig({
	site: SITE_URL,
	base: SITE_BASE,
	integrations: [
		starlight({
			title: 'Troc Backup',
			description:
				'Decentralized, zero-knowledge, post-quantum P2P backup system written in Go. Trade encrypted erasure-coded storage automatically across untrusted peers.',
			logo: {
				src: './src/assets/tbr-logo.svg',
				alt: 'Troc Backup logo',
			},
			favicon: '/favicon.svg',
			customCss: ['./src/styles/custom.css'],
			social: [
				{
					icon: 'github',
					label: 'GitHub',
					href: REPO_URL,
				},
			],
			editLink: {
				baseUrl: `${REPO_URL}/edit/main/site/`,
			},
			sidebar: [
				{
					label: 'Start Here',
					items: [
						{ label: 'Getting Started', slug: 'guides/getting-started' },
						{ label: 'Security Model & Keys', slug: 'guides/security-model' },
						{ label: 'Crypto Benchmarks', slug: 'guides/benchmarks' },
					],
				},
				{
					label: 'Disaster Recovery',
					items: [
						{ label: 'Client Recovery', slug: 'recovery/client' },
						{ label: 'Server Recovery', slug: 'recovery/server' },
					],
				},
				{
					label: 'Reference',
					items: [
						{ label: 'Client Commands', slug: 'reference/client-commands' },
						{ label: 'Client Configuration', slug: 'reference/client-config' },
						{ label: 'Server Configuration', slug: 'reference/server-config' },
					],
				},
				{
					label: 'Architecture & Internals',
					items: [
						{ label: 'Client Upload Pipeline', slug: 'architecture/upload-pipeline' },
						{ label: 'P2P Transfer Pipeline', slug: 'architecture/p2p-transfers' },
						{ label: 'DHT Discovery & Adoption', slug: 'architecture/dht-adoption' },
						{ label: 'Post-Quantum Roadmap', slug: 'architecture/pqc-roadmap' },
						{ label: 'Org Membership Certificates', slug: 'architecture/org-certificates' },
					],
				},
				{
					label: 'Testing',
					items: [
						{ label: 'Multi-Node Swarm Testing', slug: 'testing/swarm-testing' },
						{ label: 'Integration Testing', slug: 'testing/integration-testing' },
					],
				},
			],
		}),
	],
});
