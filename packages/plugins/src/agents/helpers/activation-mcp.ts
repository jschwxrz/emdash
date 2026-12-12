// Both CLIs accept an inline JSON server and expand the header from the launch environment.
// Bind the value with '=' so the CLI cannot consume a trailing positional prompt.
export function inlineMcpConfig(url: string, variable: string) {
  const headers = { Authorization: 'Bearer ${' + variable + '}' };
  const mcpServers = { emdash: { type: 'http', url, headers } };
  return { args: ['--mcp-config=' + JSON.stringify({ mcpServers })] };
}
