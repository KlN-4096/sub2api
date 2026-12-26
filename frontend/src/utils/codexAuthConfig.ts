/**
 * Codex 0.164 checks a static actor header when registering its native image
 * extension for a custom API-key provider. The marker is not a credential;
 * requests authenticate with the provider's normal bearer token.
 */
export const codexToolKeyEnv = 'SUB2API_API_KEY'

export function buildCodexApiKeyAuthConfig(apiKey: string, useTools = false): string {
  const auth = useTools
    ? `env_key = "${codexToolKeyEnv}"`
    : `experimental_bearer_token = ${JSON.stringify(apiKey)}`
  return `requires_openai_auth = false
${auth}
http_headers = { "x-openai-actor-authorization" = "local-image-extension" }`
}
