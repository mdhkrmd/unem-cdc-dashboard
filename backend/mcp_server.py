from __future__ import annotations

import json
import os

from fastmcp import FastMCP, Context
from fastmcp.dependencies import CurrentContext

from ai_tools import (
    create_connector_tool,
    create_sink_connector_tool,
    create_source_connector_tool,
    delete_connector_tool,
    diagnose_connector_issue_tool,
    generate_sink_connector_config_tool,
    generate_source_connector_config_tool,
    get_connector_config_tool,
    get_connector_status_tool,
    get_connector_trace_log_tool,
    list_connectors_tool,
    list_sink_targets_tool,
    lookup_cdc_docs_tool,
    validate_connector_config_tool,
)
from env_utils import load_root_env


load_root_env()


def _connect_base_url() -> str:
    return os.getenv("KAFKA_CONNECT_URL", "http://localhost:8083").rstrip("/")


def _selected_connect_base_url(connect_url: str | None = None) -> str:
    if connect_url and connect_url.strip():
        return connect_url.strip().rstrip("/")
    return _connect_base_url()


def create_mcp_server() -> FastMCP:
    mcp = FastMCP("CDC MCP Server")

    @mcp.tool
    async def list_connectors(ctx: Context, connect_url: str | None = None) -> dict:
        """List connector Kafka Connect yang tersedia untuk observasi CDC."""
        await ctx.info("Mengambil daftar connector dari Kafka Connect")
        return list_connectors_tool(_selected_connect_base_url(connect_url))

    @mcp.tool
    async def get_connector_status(
        connector_name: str, ctx: Context, connect_url: str | None = None
    ) -> dict:
        """Ambil status detail connector, termasuk status connector dan tasks."""
        await ctx.info(f"Mengambil status connector: {connector_name}")
        return get_connector_status_tool(_selected_connect_base_url(connect_url), connector_name)

    @mcp.tool
    async def get_connector_config(
        connector_name: str, ctx: Context, connect_url: str | None = None
    ) -> dict:
        """Ambil konfigurasi connector berdasarkan nama connector."""
        await ctx.info(f"Mengambil config connector: {connector_name}")
        return get_connector_config_tool(_selected_connect_base_url(connect_url), connector_name)

    @mcp.tool
    async def get_connector_trace_log(
        connector_name: str, ctx: Context, connect_url: str | None = None
    ) -> dict:
        """Ambil trace error/log yang tersedia dari Kafka Connect status API."""
        await ctx.info(f"Mengambil trace connector: {connector_name}")
        return get_connector_trace_log_tool(_selected_connect_base_url(connect_url), connector_name)

    @mcp.tool
    async def diagnose_connector_issue(
        connector_name: str, ctx: Context, connect_url: str | None = None
    ) -> dict:
        """Analisis status, trace, dan config connector untuk troubleshooting awal."""
        await ctx.info(f"Mendiagnosis connector: {connector_name}")
        return diagnose_connector_issue_tool(_selected_connect_base_url(connect_url), connector_name)

    @mcp.tool
    async def list_sink_targets(ctx: Context) -> dict:
        """List sink target yang terdaftar di registry backend."""
        await ctx.info("Mengambil sink target registry")
        return list_sink_targets_tool()

    @mcp.tool
    async def lookup_cdc_docs(topic: str, ctx: Context) -> dict:
        """Ambil ringkasan dokumentasi internal CDC per engine/topik."""
        await ctx.info(f"Mencari dokumentasi CDC untuk topic: {topic}")
        return lookup_cdc_docs_tool(topic)

    @mcp.tool
    async def validate_connector_config(profile: str, config: dict, ctx: Context) -> dict:
        """Validasi draft konfigurasi connector sebelum dieksekusi."""
        await ctx.info(f"Memvalidasi connector config profile={profile}")
        return validate_connector_config_tool(profile, config)

    @mcp.tool
    async def generate_source_connector_config(
        source_type: str,
        connector_name: str,
        host: str,
        port: str,
        database: str,
        username: str,
        password: str,
        schema: str | None = None,
        table: str | None = None,
        topic_prefix: str | None = None,
        ctx: Context = CurrentContext(),
    ) -> dict:
        """Generate draft konfigurasi source connector Debezium."""
        await ctx.info(f"Generate source connector draft: {connector_name}")
        return generate_source_connector_config_tool(
            source_type=source_type,
            connector_name=connector_name,
            host=host,
            port=port,
            database=database,
            username=username,
            password=password,
            schema=schema,
            table=table,
            topic_prefix=topic_prefix,
        )

    @mcp.tool
    async def generate_sink_connector_config(
        sink_type: str,
        connector_name: str,
        topics: str,
        destination_host: str,
        destination_port: str,
        database: str,
        username: str,
        password: str,
        table_name: str | None = None,
        ctx: Context = CurrentContext(),
    ) -> dict:
        """Generate draft konfigurasi sink connector."""
        await ctx.info(f"Generate sink connector draft: {connector_name}")
        return generate_sink_connector_config_tool(
            sink_type=sink_type,
            connector_name=connector_name,
            topics=topics,
            destination_host=destination_host,
            destination_port=destination_port,
            database=database,
            username=username,
            password=password,
            table_name=table_name,
        )

    @mcp.tool
    async def create_connector(
        connector_name: str,
        config: dict,
        ctx: Context,
        connect_url: str | None = None,
    ) -> dict:
        """Buat connector baru langsung ke Kafka Connect dari config lengkap."""
        await ctx.warning(
            f"Membuat connector '{connector_name}'. Pastikan config sudah direview sebelum tool ini dipanggil."
        )
        return create_connector_tool(_selected_connect_base_url(connect_url), connector_name, config)

    @mcp.tool
    async def delete_connector(
        connector_name: str,
        ctx: Context,
        connect_url: str | None = None,
    ) -> dict:
        """Hapus connector dari Kafka Connect berdasarkan nama connector."""
        await ctx.warning(
            f"Menghapus connector '{connector_name}'. Pastikan action ini memang diminta secara eksplisit."
        )
        return delete_connector_tool(_selected_connect_base_url(connect_url), connector_name)

    @mcp.tool
    async def create_source_connector(
        source_type: str,
        connector_name: str,
        host: str,
        port: str,
        database: str,
        username: str,
        password: str,
        schema: str | None = None,
        table: str | None = None,
        topic_prefix: str | None = None,
        connect_url: str | None = None,
        ctx: Context = CurrentContext(),
    ) -> dict:
        """Generate, validasi, lalu create source connector baru."""
        await ctx.warning(
            f"Membuat source connector '{connector_name}'. Pastikan koneksi dan privilege source sudah siap."
        )
        return create_source_connector_tool(
            base_url=_selected_connect_base_url(connect_url),
            source_type=source_type,
            connector_name=connector_name,
            host=host,
            port=port,
            database=database,
            username=username,
            password=password,
            schema=schema,
            table=table,
            topic_prefix=topic_prefix,
        )

    @mcp.tool
    async def create_sink_connector(
        sink_type: str,
        connector_name: str,
        topics: str,
        destination_host: str,
        destination_port: str,
        database: str,
        username: str,
        password: str,
        table_name: str | None = None,
        connect_url: str | None = None,
        ctx: Context = CurrentContext(),
    ) -> dict:
        """Generate, validasi, lalu create sink connector baru."""
        await ctx.warning(
            f"Membuat sink connector '{connector_name}'. Pastikan topic dan target sink sudah benar."
        )
        return create_sink_connector_tool(
            base_url=_selected_connect_base_url(connect_url),
            sink_type=sink_type,
            connector_name=connector_name,
            topics=topics,
            destination_host=destination_host,
            destination_port=destination_port,
            database=database,
            username=username,
            password=password,
            table_name=table_name,
        )

    @mcp.resource("cdc://connectors")
    def connectors_resource() -> dict:
        """Snapshot daftar connector saat ini."""
        return list_connectors_tool(_connect_base_url())

    @mcp.resource("cdc://sink-targets")
    def sink_targets_resource() -> dict:
        """Snapshot sink target registry."""
        return list_sink_targets_tool()

    @mcp.resource("cdc://docs/{topic}")
    def docs_resource(topic: str) -> dict:
        """Resource dokumentasi internal CDC per topic."""
        return lookup_cdc_docs_tool(topic)

    @mcp.prompt
    def troubleshoot_connector_prompt(connector_name: str) -> str:
        """Prompt template untuk analisis issue connector CDC."""
        diagnosis = diagnose_connector_issue_tool(_connect_base_url(), connector_name)
        return (
            "Bantu analisis connector CDC berikut secara terstruktur.\n"
            f"Nama connector: {connector_name}\n"
            f"Diagnosis awal: {json.dumps(diagnosis, ensure_ascii=False)}\n"
            "Jelaskan temuan utama, kemungkinan akar masalah, dan langkah investigasi selanjutnya."
        )

    @mcp.prompt
    def review_connector_config_prompt(profile: str, config: str) -> str:
        """Prompt template untuk review draft connector config."""
        return (
            "Tinjau draft connector CDC berikut.\n"
            f"Profile: {profile}\n"
            f"Config: {config}\n"
            "Cari field wajib yang hilang, risiko konfigurasi, dan saran perbaikan yang praktis."
        )

    return mcp


mcp = create_mcp_server()


if __name__ == "__main__":
    transport = os.getenv("FASTMCP_TRANSPORT", "stdio").strip() or "stdio"
    host = os.getenv("FASTMCP_HOST", "0.0.0.0").strip() or "0.0.0.0"
    port = int(os.getenv("FASTMCP_PORT", "8001"))

    if transport == "http":
        mcp.run(transport="http", host=host, port=port)
    else:
        mcp.run()
