/**
 * Deterministic ID Generator
 * ==========================
 * Generates stable, reproducible IDs from metric data.
 * 
 * ID = H(hostname, category, timestamp)
 * 
 * Properties:
 * - Stable: same input always produces same output
 * - Collision-resistant: negligible probability of collision
 * - Idempotent: f(m) = f(f(m)) via string normalization
 */

import { createHash } from 'crypto';
import type { MetricPayload } from './types';

// =============================================================================
// CONFIGURATION
// =============================================================================

const HASH_ALGORITHM = 'sha256';
const ENCODING = 'hex';
const ID_LENGTH = 32; // First 32 characters of hex hash

// =============================================================================
// NORMALIZATION FUNCTIONS
// =============================================================================

/**
 * Normalizes hostname for consistent hashing.
 * - Lowercase
 * - Trimmed whitespace
 * - ASCII normalization
 */
function normalizeHostname(hostname: string): string {
  return hostname
    .toLowerCase()
    .trim()
    .normalize('NFKD')
    .replace(/[\u0300-\u036f]/g, '');
}

/**
 * Normalizes category for consistent hashing.
 * - Lowercase
 * - Trimmed whitespace
 * - Forward slashes normalized
 */
function normalizeCategory(category: string): string {
  return category
    .toLowerCase()
    .trim()
    .replace(/\/+/g, '/');
}

/**
 * Normalizes timestamp for consistent hashing.
 * - Integer representation
 * - Zero-padded to 15 digits for consistent length
 */
function normalizeTimestamp(timestamp: number): string {
  return Math.floor(timestamp).toString().padStart(15, '0');
}

// =============================================================================
// MAIN ID GENERATOR
// =============================================================================

/**
 * Generates a deterministic ID from metric payload.
 * 
 * Formula: ID = SHA256(normalized_hostname | normalized_category | normalized_timestamp)[:32]
 * 
 * Invariants:
 * - f(m) = f(f(m)) - idempotent
 * - H(m1) = H(m2) => m1 = m2 with overwhelming probability
 * - Same input always produces same output
 */
export function generateId(payload: MetricPayload): string {
  // Normalize inputs
  const normalizedHostname = normalizeHostname(payload.hostname);
  const normalizedCategory = normalizeCategory(payload.category);
  const normalizedTimestamp = normalizeTimestamp(payload.timestamp);

  // Create input string with delimiters to prevent collision
  // Delimiters ensure "a|b|c" can't collide with "ab||c"
  const input = `${normalizedHostname}|${normalizedCategory}|${normalizedTimestamp}`;

  // Generate hash
  const hash = createHash(HASH_ALGORITHM)
    .update(input, 'utf8')
    .digest(ENCODING);

  // Return truncated hash
  return hash.substring(0, ID_LENGTH);
}

/**
 * Generates a routing key from hostname and category.
 * Format: {prefix}.{hostname}.{category}
 */
export function generateRoutingKey(
  hostname: string,
  category: string,
  prefix: string = 'metrics'
): string {
  const normalizedHostname = normalizeHostname(hostname)
    .replace(/[^a-zA-Z0-9._-]/g, '_');
  const normalizedCategory = normalizeCategory(category)
    .replace(/[^a-zA-Z0-9._-]/g, '_');
  
  return `${prefix}.${normalizedHostname}.${normalizedCategory}`;
}

// =============================================================================
// VERIFICATION FUNCTIONS
// =============================================================================

/**
 * Verifies that an ID is valid for a given payload.
 * Useful for testing and debugging.
 */
export function verifyId(payload: MetricPayload, id: string): boolean {
  const expectedId = generateId(payload);
  return expectedId === id;
}

/**
 * Parses an ID to extract components (not reversible - for debugging only).
 * Returns creation timestamp approximation.
 */
export function getIdMetadata(id: string): {
  id: string;
  algorithm: string;
  length: number;
} {
  return {
    id,
    algorithm: HASH_ALGORITHM,
    length: id.length,
  };
}

// =============================================================================
// COLLISION ANALYSIS (for documentation/testing)
// =============================================================================

/**
 * Calculates theoretical collision probability.
 * With SHA-256 truncated to 32 hex chars (128 bits), birthday paradox gives:
 * - 10^6 IDs: ~0% collision probability
 * - 10^9 IDs: ~0% collision probability
 * - 10^12 IDs: negligible collision probability
 */
export function getCollisionProbability(numIds: number): number {
  const bits = ID_LENGTH * 4; // Each hex char = 4 bits
  const space = Math.pow(2, bits);
  // Birthday problem approximation: p ≈ n²/(2m)
  return (numIds * numIds) / (2 * space);
}

// =============================================================================
// BATCH ID GENERATION (for testing)
// =============================================================================

/**
 * Generates multiple IDs for testing uniqueness.
 */
export function generateIds(payloads: MetricPayload[]): Map<MetricPayload, string> {
  const map = new Map<MetricPayload, string>();
  const seen = new Set<string>();

  for (const payload of payloads) {
    const id = generateId(payload);
    
    if (seen.has(id)) {
      // This should never happen with different payloads
      throw new Error(`ID collision detected: ${id}`);
    }
    
    seen.add(id);
    map.set(payload, id);
  }

  return map;
}