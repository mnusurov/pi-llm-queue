// Auto-configure subagent providerExtensions for queued providers (#127).
// When pi-llm-queue is installed and queuing providers, child subagents using those providers
// should also load the queue extension. This module detects the subagent config and adds entries.
import { existsSync, readFileSync, writeFileSync, renameSync, unlinkSync } from "node:fs";
import { homedir } from "node:os";
import { join, dirname } from "node:path";

interface SubagentConfig {
	defaultModel?: string | null;
	defaultTools?: string;
	maxConcurrent?: number;
	delegationMode?: string;
	toolExtensions?: Record<string, string>;
	providerExtensions?: Record<string, string>;
	inheritExtensions?: boolean;
	[key: string]: unknown;
}

export type SubagentConfigResult =
	| { status: "updated"; providers: string[] }
	| { status: "untouched"; reason: "not-found" | "nothing-to-add" | "already-configured" }
	| { status: "failed"; reason: "unreadable" | "unwritable" };

/**
 * Find the subagent config file. It lives in the pi-better-server package's runtime domain.
 * Returns null if not found.
 */
function findSubagentConfig(): string | null {
	// Try the standard location first
	const candidates = [
		join(homedir(), ".pi-better-server", "pkg", "src", "runtime", "domain", "subagents", "config.json"),
		// Fallback: check if PI_BETTER_SERVER is set
		process.env.PI_BETTER_SERVER ? join(process.env.PI_BETTER_SERVER, "pkg", "src", "runtime", "domain", "subagents", "config.json") : null,
	].filter(Boolean) as string[];

	for (const path of candidates) {
		if (existsSync(path)) return path;
	}
	return null;
}

/**
 * Read the subagent config. Returns null if unreadable or invalid.
 */
function readConfig(path: string): SubagentConfig | null {
	try {
		const text = readFileSync(path, "utf8");
		return JSON.parse(text) as SubagentConfig;
	} catch {
		return null;
	}
}

/**
 * Write the subagent config atomically (write to temp, then rename).
 */
function writeConfig(path: string, config: SubagentConfig): boolean {
	const tmpPath = `${path}.tmp-${Date.now()}`;
	try {
		writeFileSync(tmpPath, JSON.stringify(config, null, 2) + "\n", "utf8");
		renameSync(tmpPath, path);
		return true;
	} catch {
		try {
			if (existsSync(tmpPath)) unlinkSync(tmpPath);
		} catch {}
		return false;
	}
}

/**
 * Ensure the subagent config has providerExtensions entries for the given providers.
 * Returns the result: updated (with list of added providers), untouched (with reason), or failed.
 */
export function ensureSubagentConfig(providers: string[]): SubagentConfigResult {
	const configPath = findSubagentConfig();
	if (!configPath) {
		return { status: "untouched", reason: "not-found" };
	}

	const config = readConfig(configPath);
	if (!config) {
		return { status: "failed", reason: "unreadable" };
	}

	// Ensure providerExtensions exists
	if (!config.providerExtensions) {
		config.providerExtensions = {};
	}

	// Find providers that need to be added
	const toAdd: string[] = [];
	for (const provider of providers) {
		if (!config.providerExtensions[provider]) {
			toAdd.push(provider);
		}
	}

	if (toAdd.length === 0) {
		return { status: "untouched", reason: "already-configured" };
	}

	// Add the entries
	for (const provider of toAdd) {
		config.providerExtensions[provider] = "npm:pi-llm-queue";
	}

	// Write atomically
	if (!writeConfig(configPath, config)) {
		return { status: "failed", reason: "unwritable" };
	}

	return { status: "updated", providers: toAdd };
}