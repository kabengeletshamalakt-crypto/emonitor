/**
 * Strict Payload Validator
 * ========================
 * Validates incoming metric payloads with strict constraints.
 * No implicit coercion, no silent fixes.
 */

import type { MetricPayload, ValidationResult, ValidationError } from './types';

// =============================================================================
// VALIDATION CONSTRAINTS
// =============================================================================

const CONSTRAINTS = {
  HOSTNAME: {
    minLength: 1,
    maxLength: 256,
    pattern: /^[a-zA-Z0-9][a-zA-Z0-9\-._]*[a-zA-Z0-9]$|^[a-zA-Z0-9]$/,
  },
  CATEGORY: {
    minLength: 1,
    maxLength: 128,
    pattern: /^[a-zA-Z0-9][a-zA-Z0-9\-._/]*$/,
  },
  TIMESTAMP: {
    min: 946684800,      // Year 2000
    max: 4102444800,     // Year 2100
  },
  METRICS: {
    minCount: 1,
    maxCount: 50,
    keyMaxLength: 64,
    valueMin: -1e308,
    valueMax: 1e308,
  },
} as const;

// =============================================================================
// VALIDATION FUNCTIONS
// =============================================================================

function validateHostname(hostname: unknown): ValidationError | null {
  if (typeof hostname !== 'string') {
    return {
      field: 'hostname',
      message: 'hostname must be a string',
      value: typeof hostname,
    };
  }

  if (hostname.length < CONSTRAINTS.HOSTNAME.minLength) {
    return {
      field: 'hostname',
      message: `hostname must be at least ${CONSTRAINTS.HOSTNAME.minLength} character`,
      value: hostname,
    };
  }

  if (hostname.length > CONSTRAINTS.HOSTNAME.maxLength) {
    return {
      field: 'hostname',
      message: `hostname must not exceed ${CONSTRAINTS.HOSTNAME.maxLength} characters`,
      value: `${hostname.substring(0, 20)}...`,
    };
  }

  if (!CONSTRAINTS.HOSTNAME.pattern.test(hostname)) {
    return {
      field: 'hostname',
      message: 'hostname contains invalid characters',
      value: hostname,
    };
  }

  return null;
}

function validateCategory(category: unknown): ValidationError | null {
  if (typeof category !== 'string') {
    return {
      field: 'category',
      message: 'category must be a string',
      value: typeof category,
    };
  }

  if (category.length < CONSTRAINTS.CATEGORY.minLength) {
    return {
      field: 'category',
      message: `category must be at least ${CONSTRAINTS.CATEGORY.minLength} character`,
      value: category,
    };
  }

  if (category.length > CONSTRAINTS.CATEGORY.maxLength) {
    return {
      field: 'category',
      message: `category must not exceed ${CONSTRAINTS.CATEGORY.maxLength} characters`,
      value: `${category.substring(0, 20)}...`,
    };
  }

  if (!CONSTRAINTS.CATEGORY.pattern.test(category)) {
    return {
      field: 'category',
      message: 'category contains invalid characters',
      value: category,
    };
  }

  return null;
}

function validateTimestamp(timestamp: unknown): ValidationError | null {
  if (typeof timestamp !== 'number') {
    return {
      field: 'timestamp',
      message: 'timestamp must be a number',
      value: typeof timestamp,
    };
  }

  if (!Number.isInteger(timestamp)) {
    return {
      field: 'timestamp',
      message: 'timestamp must be an integer (Unix timestamp)',
      value: timestamp,
    };
  }

  if (timestamp < CONSTRAINTS.TIMESTAMP.min) {
    return {
      field: 'timestamp',
      message: `timestamp must be >= year 2000 (${CONSTRAINTS.TIMESTAMP.min})`,
      value: timestamp,
    };
  }

  if (timestamp > CONSTRAINTS.TIMESTAMP.max) {
    return {
      field: 'timestamp',
      message: `timestamp must be <= year 2100 (${CONSTRAINTS.TIMESTAMP.max})`,
      value: timestamp,
    };
  }

  return null;
}

function validateMetrics(metrics: unknown): ValidationError | null {
  if (typeof metrics !== 'object' || metrics === null) {
    return {
      field: 'metrics',
      message: 'metrics must be an object',
      value: typeof metrics,
    };
  }

  const metricsObj = metrics as Record<string, unknown>;
  const keys = Object.keys(metricsObj);

  if (keys.length < CONSTRAINTS.METRICS.minCount) {
    return {
      field: 'metrics',
      message: `metrics must contain at least ${CONSTRAINTS.METRICS.minCount} metric`,
      value: `${keys.length} metrics`,
    };
  }

  if (keys.length > CONSTRAINTS.METRICS.maxCount) {
    return {
      field: 'metrics',
      message: `metrics must not exceed ${CONSTRAINTS.METRICS.maxCount} metrics`,
      value: `${keys.length} metrics`,
    };
  }

  for (const key of keys) {
    // Validate key
    if (typeof key !== 'string') {
      return {
        field: 'metrics',
        message: 'metric keys must be strings',
        value: key,
      };
    }

    if (key.length > CONSTRAINTS.METRICS.keyMaxLength) {
      return {
        field: `metrics.${key}`,
        message: `metric key must not exceed ${CONSTRAINTS.METRICS.keyMaxLength} characters`,
        value: key,
      };
    }

    // Validate value
    const value = metricsObj[key];
    if (typeof value !== 'number') {
      return {
        field: `metrics.${key}`,
        message: 'metric value must be a number',
        value: typeof value,
      };
    }

    if (!Number.isFinite(value)) {
      return {
        field: `metrics.${key}`,
        message: 'metric value must be a finite number',
        value: value,
      };
    }

    if (value < CONSTRAINTS.METRICS.valueMin || value > CONSTRAINTS.METRICS.valueMax) {
      return {
        field: `metrics.${key}`,
        message: 'metric value is out of acceptable range',
        value: value,
      };
    }
  }

  return null;
}

// =============================================================================
// MAIN VALIDATION FUNCTION
// =============================================================================

/**
 * Validates a raw payload object strictly.
 * Returns validation result with errors if any.
 */
export function validatePayload(raw: unknown): ValidationResult {
  const errors: ValidationError[] = [];

  // Check if raw is an object
  if (typeof raw !== 'object' || raw === null) {
    return {
      valid: false,
      errors: [{
        field: 'root',
        message: 'payload must be a JSON object',
        value: typeof raw,
      }],
    };
  }

  const obj = raw as Record<string, unknown>;

  // Validate required fields exist
  const requiredFields = ['hostname', 'category', 'timestamp', 'metrics'];
  for (const field of requiredFields) {
    if (!(field in obj)) {
      errors.push({
        field,
        message: `required field '${field}' is missing`,
      });
    }
  }

  // If missing required fields, return early
  if (errors.length > 0) {
    return { valid: false, errors };
  }

  // Validate each field
  const hostnameError = validateHostname(obj.hostname);
  if (hostnameError) errors.push(hostnameError);

  const categoryError = validateCategory(obj.category);
  if (categoryError) errors.push(categoryError);

  const timestampError = validateTimestamp(obj.timestamp);
  if (timestampError) errors.push(timestampError);

  const metricsError = validateMetrics(obj.metrics);
  if (metricsError) errors.push(metricsError);

  // Return result
  if (errors.length > 0) {
    return { valid: false, errors };
  }

  // Payload is valid - construct typed object
  return {
    valid: true,
    errors: [],
    payload: {
      hostname: obj.hostname as string,
      category: obj.category as string,
      timestamp: obj.timestamp as number,
      metrics: obj.metrics as Record<string, number>,
    },
  };
}

/**
 * Validates Content-Type header strictly.
 */
export function validateContentType(contentType: string | undefined): boolean {
  if (!contentType) {
    return false;
  }
  
  // Allow 'application/json' with optional charset
  const normalized = contentType.toLowerCase().trim();
  return (
    normalized === 'application/json' ||
    normalized.startsWith('application/json;')
  );
}

/**
 * Validates payload size.
 */
export function validatePayloadSize(
  contentLength: string | undefined,
  maxSize: number
): { valid: boolean; size?: number } {
  if (!contentLength) {
    return { valid: true }; // No content-length header, will be checked on body
  }

  const size = parseInt(contentLength, 10);
  if (isNaN(size) || size < 0) {
    return { valid: false };
  }

  return {
    valid: size <= maxSize,
    size,
  };
}