# Provenance of mcp_publisher_bodies.json

- source: galvanic/test/fixtures/mcp_publisher_bodies.json
- generator: galvanic/test/core/services/mqtt/mcp_publisher_fixture_test.dart (run with --dart-define=GW_WRITE_MCP_FIXTURE=true)
- app commit: 6a767c64 (2026-12-22, galvanicvoice#1853)
- copied: 2026-12-22
- sha256: 034e291992f84b89fcfcbe6d363cf0f84f9c4267f96a2b70f8884b3bdf3e3c96

The file is an exact copy; it is not edited here. A change of any app publisher it pins fails the
app test until the fixture is regenerated, and the regenerated file fails FX0 here until it is
copied again.
