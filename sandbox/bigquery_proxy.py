"""Sits between dbt and the BigQuery emulator, and covers what emulator v0.8.1 lacks. dbt's own SQL stays
standard BigQuery SQL: only the copy sent to the emulator is adapted.

    routines.list                   not supported (a 500 that clients retry for minutes): answered as empty
    CREATE SCHEMA                   accepted but creates nothing: created through the API
    ALTER TABLE ... ADD COLUMN      accepted but adds nothing: the table is rebuilt with the column
    CREATE OR REPLACE TABLE / VIEW  fails when the name exists: dropped first
    MERGE ... USING (<query>)       only a table is accepted: the query is saved as a table first
    load jobs (dbt seed)            lower-case types and a default source format are rejected: filled in
    query errors                    returned as 500, which clients retry: returned as 400
    job statistics                  every job is reported as SELECT: the real statement type and target are set

Differences from real BigQuery to remember: a failed CREATE OR REPLACE loses the old table here, and
partitioning, clustering, permissions and cost are not simulated. Listens on 127.0.0.1 only.
"""

import http.client
import json
import re
import sys
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

COMMENT = re.compile(r"/\*.*?\*/|^[ \t]*--[^\n]*$", re.S | re.M)
NAME = r"((?:`[^`]+`|[\w-]+)(?:\.(?:`[^`]+`|[\w-]+))*)"
CREATE = re.compile(rf"\s*create\s+(or\s+replace\s+)?(table|view)\s+(?:if\s+not\s+exists\s+)?{NAME}", re.I)
SCHEMA = re.compile(rf"\s*create\s+schema\s+(?:if\s+not\s+exists\s+)?{NAME}", re.I)
ALTER = re.compile(rf"\s*alter\s+table\s+{NAME}\s+(add\s+column\b.*)", re.I | re.S)
NEW_COLUMN = re.compile(r"add\s+column\s+(?:if\s+not\s+exists\s+)?(`?\w+`?)\s+(\w+)", re.I)
MERGE = re.compile(rf"\s*merge\s+(?:into\s+)?{NAME}.*?\busing\s*\(", re.I | re.S)
TOKEN = re.compile(r"'(?:\\.|[^'\\])*'|\"(?:\\.|[^\"\\])*\"|`[^`]*`|--[^\n]*|[()]")
jobs: dict[str, tuple[str | None, dict | None]] = {}


def closing_paren(sql: str, start: int) -> int:
    """The index of the ")" closing a "(" just before start, ignoring strings and comments."""
    depth = 1
    for token in TOKEN.finditer(sql, start):
        depth += {"(": 1, ")": -1}.get(token.group(), 0)
        if depth == 0:
            return token.start()
    raise ValueError("unbalanced parentheses in MERGE")


def table_reference(name: str, project: str) -> dict:
    parts = name.replace("`", "").split(".")
    return dict(zip(("projectId", "datasetId", "tableId"), ([project] + parts)[-3:], strict=True))


class Proxy(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    upstream = 0

    def forward(self, method, path, body, headers):
        connection = http.client.HTTPConnection("127.0.0.1", self.upstream, timeout=60)
        connection.request(method, path, body, headers)
        response = connection.getresponse()
        result = response.status, response.getheaders(), response.read()
        connection.close()
        return result

    def run(self, sql: str, project: str) -> None:
        body = json.dumps({"query": sql, "useLegacySql": False})
        path = f"/bigquery/v2/projects/{project}/queries"
        status, _, data = self.forward("POST", path, body, {"Content-Type": "application/json"})
        if status >= 400:
            raise RuntimeError(data.decode())

    def adapt(self, sql: str, project: str):
        """(the SQL to send, statement type or None, target table or None, a table to drop afterwards)"""
        plain = COMMENT.sub("", sql)
        if found := SCHEMA.match(plain):
            dataset = found.group(1).replace("`", "").split(".")[-1]
            path = f"/bigquery/v2/projects/{project}/datasets"
            if self.forward("GET", f"{path}/{dataset}", None, {})[0] == 404:
                reference = {"datasetReference": {"projectId": project, "datasetId": dataset}}
                self.forward("POST", path, json.dumps(reference), {"Content-Type": "application/json"})
            return "select 1", "CREATE_SCHEMA", None, None
        if found := ALTER.match(plain):
            name, additions = found.groups()
            copy = f"{table_reference(name, project)['datasetId']}.alter_{uuid.uuid4().hex[:8]}"
            columns = ", ".join(f"cast(null as {kind}) as {column}" for column, kind in NEW_COLUMN.findall(additions))
            self.run(f"create table {copy} as select *, {columns} from {name}", project)
            self.run(f"drop table {name}", project)
            self.run(f"create table {name} as select * from {copy}", project)
            return f"drop table {copy}", "ALTER_TABLE", None, None
        if found := CREATE.match(plain):
            replace, kind, name = found.groups()
            if replace:
                target = table_reference(name, project)
                path = "/bigquery/v2/projects/{projectId}/datasets/{datasetId}/tables/{tableId}".format(**target)
                status, _, existing = self.forward("GET", path, None, {})
                if status == 200:
                    self.run(f"drop {json.loads(existing)['type']} {name}", project)
            if kind.lower() == "view":
                return plain, "CREATE_VIEW", None, None
            return plain, "CREATE_TABLE_AS_SELECT", table_reference(name, project), None
        if found := MERGE.match(plain):
            end = closing_paren(plain, found.end())
            target = table_reference(found.group(1), project)
            source = f"`{project}`.`{target['datasetId']}`.`merge_source_{uuid.uuid4().hex[:8]}`"
            self.run(f"create table {source} as {plain[found.end() : end]}", project)
            return plain[: found.end() - 1] + source + plain[end + 1 :], "MERGE", None, source
        return sql, None, None, None

    def handle_request(self):
        body = self.rfile.read(int(self.headers.get("Content-Length") or 0))
        path = self.path.split("?")[0]
        project = (re.search(r"/projects/([^/]+)", path) or [None, ""])[1]
        if self.command == "GET" and re.search(r"/datasets/[^/]+/routines$", path):
            return self.reply(200, [("Content-Type", "application/json")], b"{}")
        cleanup, job_id = None, None
        if self.command == "POST" and path.endswith("/jobs") and not path.startswith("/upload"):
            request = json.loads(body)
            query = request.get("configuration", {}).get("query")
            if query:
                try:
                    query["query"], kind, target, cleanup = self.adapt(query["query"], project)
                except RuntimeError as error:
                    return self.reply(400, [("Content-Type", "application/json")], str(error).encode())
                job_id = request["jobReference"]["jobId"]
                jobs[job_id] = kind, target
                body = json.dumps(request).encode()
        elif self.command == "POST" and path.startswith("/upload") and body.startswith(b"{"):
            request = json.loads(body)
            load = request["configuration"]["load"]
            load.setdefault("sourceFormat", "CSV")
            for field in load.get("schema", {}).get("fields", []):
                field["type"] = field["type"].upper()
            body = json.dumps(request).encode()
        elif self.command == "GET" and (found := re.search(r"/jobs/([^/]+)$", path)):
            job_id = found[1]
        skip = ("host", "accept-encoding", "content-length")
        headers = {k: v for k, v in self.headers.items() if k.lower() not in skip}
        status, response_headers, data = self.forward(self.command, self.path, body, headers)
        if status == 500:  # a query error, not an outage: clients must report it, not retry it
            status = 400
        if cleanup:
            self.run(f"drop table if exists {cleanup}", project)
        if job_id in jobs and status == 200:
            kind, target = jobs[job_id]
            job = json.loads(data)
            job.setdefault("statistics", {}).setdefault("query", {})["statementType"] = kind
            if target:
                job["configuration"]["query"]["destinationTable"] = target
            data = json.dumps(job).encode()
        self.reply(status, response_headers, data)

    def reply(self, status, headers, data):
        self.send_response(status)
        for name, value in headers:
            if name.lower() not in ("content-length", "transfer-encoding", "connection"):
                self.send_header(name, value)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    do_GET = do_POST = do_PUT = do_PATCH = do_DELETE = handle_request

    def log_message(self, *args):
        pass


if __name__ == "__main__":
    port, Proxy.upstream = int(sys.argv[1]), int(sys.argv[2])
    ThreadingHTTPServer(("127.0.0.1", port), Proxy).serve_forever()
