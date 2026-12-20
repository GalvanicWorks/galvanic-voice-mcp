# Provenance of mcp_publisher_bodies.json

- source: galvanic/test/fixtures/mcp_publisher_bodies.json
- generator: galvanic/test/core/services/mqtt/mcp_publisher_fixture_test.dart (run with --dart-define=GW_WRITE_MCP_FIXTURE=true)
- app commit: b055a114 (2026-12-20, #1810)
- copied: 2026-12-20
- sha256: 64be9e5523c723a77b8fa179515fdb8fe6f6f529fc61d1732d5245fa8a2d68a7

The file is an exact copy; it is not edited here. A change of any app publisher it pins fails the
app test until the fixture is regenerated, and the regenerated file fails FX0 here until it is
copied again.
