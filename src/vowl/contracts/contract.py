import contextvars
import ipaddress
import os
import posixpath
import re
import socket
import warnings
from collections.abc import Mapping
from contextlib import contextmanager
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any
from urllib.parse import urljoin, urlparse

import yaml
from jsonpath_ng import parse as jsonpath_parse

from .keys import primary_key_columns
from .models import SUPPORTED_VERSIONS, validate_contract
from .models.ODCS_types import DataContract, Server

if TYPE_CHECKING:
    from .check_reference import CheckReference


# Maximum number of HTTP redirects to follow when fetching a remote contract.
_MAX_HTTP_REDIRECTS = 5


class ContractURLError(ValueError):
    """Raised when a contract URL is disallowed (e.g. points at an internal host)."""


def _is_disallowed_ip(ip: ipaddress.IPv4Address | ipaddress.IPv6Address) -> bool:
    """Return True for IPs that must not be fetched (SSRF protection).

    Blocks loopback, private (RFC1918 / ULA), link-local (incl. the cloud
    metadata address 169.254.169.254), reserved, multicast and unspecified
    addresses. IPv4-mapped IPv6 addresses are unwrapped and re-checked.
    """
    if getattr(ip, "ipv4_mapped", None) is not None:
        ip = ip.ipv4_mapped  # type: ignore[assignment]
    return ip.is_private or ip.is_loopback or ip.is_link_local or ip.is_reserved or ip.is_multicast or ip.is_unspecified


# Pins the IP address that the HTTP client is allowed to connect to for the
# current fetch, keyed by hostname. Set by ``_pinned_dns`` around each request so
# the outbound connection uses the exact address we validated, closing the
# DNS-rebinding TOCTOU between validation and connection. Uses a ContextVar so it
# is isolated per thread / async task and needs no global lock.
_pinned_dns_target: contextvars.ContextVar[tuple[str, str] | None] = contextvars.ContextVar(
    "_vowl_pinned_dns_target", default=None
)
_dns_pin_installed = False


def _install_dns_pin() -> None:
    """Install a one-time urllib3 hook that honours ``_pinned_dns_target``.

    urllib3 (used by requests) resolves the hostname again at connect time. We
    wrap its ``create_connection`` so that, whenever a pin is active for the host
    being dialled, the socket connects to the pre-validated IP instead of a
    freshly re-resolved (and possibly rebound) address. TLS SNI and certificate
    verification are unaffected because the request URL still carries the
    hostname. All other hosts pass through untouched.
    """
    global _dns_pin_installed
    if _dns_pin_installed:
        return
    import urllib3.util.connection as _u3_connection

    _original_create_connection = _u3_connection.create_connection

    def _pinned_create_connection(address, *args, **kwargs):  # type: ignore[no-untyped-def]
        pin = _pinned_dns_target.get()
        if pin is not None:
            host, port = address
            if host == pin[0]:
                address = (pin[1], port)
        return _original_create_connection(address, *args, **kwargs)

    _u3_connection.create_connection = _pinned_create_connection
    _dns_pin_installed = True


@contextmanager
def _pinned_dns(hostname: str, ip: str):
    """Pin *hostname* to *ip* for HTTP connections made within the block."""
    _install_dns_pin()
    token = _pinned_dns_target.set((hostname, ip))
    try:
        yield
    finally:
        _pinned_dns_target.reset(token)


def _validate_public_http_url(url: str) -> tuple[str, str]:
    """Validate that *url* is an http(s) URL that resolves to a public host.

    This is an SSRF guard for the contract-loading entry point: it blocks
    non-http(s) schemes and any host that resolves to an internal, loopback,
    link-local (cloud metadata) or otherwise reserved IP address.

    Returns the ``(hostname, ip)`` of a validated public address so the caller
    can pin the outbound connection to it (see ``_pinned_dns``), preventing a
    DNS-rebinding attacker from swapping in an internal address between this
    check and the actual request.

    Raises:
        ContractURLError: If the scheme or resolved address is not allowed.
    """
    parsed = urlparse(url)
    scheme = (parsed.scheme or "").lower()
    if scheme not in ("http", "https"):
        raise ContractURLError(f"Unsupported URL scheme '{parsed.scheme}' for contract fetch: {url}")

    hostname = parsed.hostname
    if not hostname:
        raise ContractURLError(f"Contract URL has no host: {url}")

    port = parsed.port or (443 if scheme == "https" else 80)

    try:
        addrinfos = socket.getaddrinfo(hostname, port, proto=socket.IPPROTO_TCP)
    except socket.gaierror as e:
        raise ContractURLError(f"Could not resolve contract host '{hostname}': {e}") from e

    if not addrinfos:
        raise ContractURLError(f"Could not resolve contract host '{hostname}'")

    validated_ip: str | None = None
    for *_, sockaddr in addrinfos:
        try:
            ip = ipaddress.ip_address(sockaddr[0])
        except ValueError:
            raise ContractURLError(f"Unexpected address for contract host '{hostname}': {sockaddr[0]}") from None
        if _is_disallowed_ip(ip):
            raise ContractURLError(
                f"Refusing to fetch contract from non-public address {ip} (host '{hostname}'). "
                "Only public HTTP(S) endpoints are allowed."
            )
        if validated_ip is None:
            validated_ip = sockaddr[0]

    # Every resolved address passed the check above; pin to the first one.
    # (validated_ip is always set here because addrinfos is non-empty and every
    # entry was validated, but we raise explicitly rather than assert so the
    # invariant is enforced in optimized (-O) runs too.)
    if validated_ip is None:  # pragma: no cover - defensive, unreachable
        raise ContractURLError(f"Could not resolve contract host '{hostname}'")
    return hostname, validated_ip


# Relationship-reference classification patterns (ODCS foreign keys).
# Shorthand references use dotted *names*, e.g. "orders.customer_id".
_SHORTHAND_REF_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_\-]*(?:\.[A-Za-z_][A-Za-z0-9_\-]*)+$")
# External-file references carry a "<file>.yaml#<fragment>" form, optionally
# prefixed with an http(s) scheme, e.g. "warehouse.yaml#/schema/dim/properties/sku".
_EXTERNAL_REF_RE = re.compile(r"^((?:https?://)?[A-Za-z0-9._\-/]+\.ya?ml)#(.+)$")


def _reject_duplicate_check_names(contract_data: dict[str, Any]) -> None:
    """Raise when two schemas, or two quality checks in one ``quality`` list, share a name.

    Results are keyed and saved by schema, column and check name, so two checks
    with one name on the same column, or both on the schema, would overwrite
    each other. The same name on different columns is fine.

    Two schemas with one name would map to one table, and the later one used
    to replace the earlier one's checks.

    Raises:
        ValueError: Naming the schema, the column if any, and the check.
    """
    seen_schemas: set[str] = set()
    for schema_obj in contract_data.get("schema") or []:
        schema_name = schema_obj.get("name")
        if schema_name in seen_schemas:
            raise ValueError(
                f"Two schemas are both named '{schema_name}'. "
                "Schema names must be unique in a contract, as each one maps to one table. Rename one."
            )
        if schema_name:
            seen_schemas.add(schema_name)
        lists = [(schema_name, schema_obj.get("quality"))]
        lists += [
            (f"{schema_name}.{prop.get('name')}", prop.get("quality")) for prop in schema_obj.get("properties") or []
        ]
        for label, quality in lists:
            seen: set[str] = set()
            for check in quality or []:
                name = check.get("name")
                if name is None:
                    continue
                if name in seen:
                    raise ValueError(
                        f"Two quality checks on '{label}' are both named '{name}'. "
                        "Check names must be unique per column, and per schema for schema-level checks. Rename one."
                    )
                seen.add(name)


def _check_target(ref: "CheckReference") -> str:
    """The ``target`` a check's results carry, ``<schema>.<column>`` or ``<schema>``."""
    schema = ref.get_schema_name() or ""
    column = ref.get_column_name()
    if column:
        return f"{schema}.{column}" if schema else column
    return schema


def _is_authored_name(ref: "CheckReference") -> bool:
    """Whether the contract author wrote this check's name.

    True when the check is a quality rule with a ``name`` or ``id``. Generated
    checks point at a property attribute or a relationship. A relationship can
    have an ``id`` of its own, but that does not name its foreign key check, so
    their names are always vowl's.
    """
    if ".quality[" not in ref.path:
        return False
    raw = ref._contract.resolve(ref.path)
    return isinstance(raw, dict) and bool(raw.get("name") or raw.get("id"))


def _number_clashing_names(refs: list["CheckReference"]) -> None:
    """Make each check's name unique on its target, or raise when the author clashed.

    A check is identified by its schema, target and name in every output, so
    two checks with one name on one target would merge. A clash between two
    names the author wrote, or between an author's name and one vowl
    generates, raises. A clash between names vowl made up (a fallback for a
    check with no name, or a relationship declared twice) numbers the later
    ones ``_2``, ``_3`` in contract order. Names are compared exactly.

    Raises:
        ValueError: Naming the target and the check.
    """
    keyed = [(ref, _check_target(ref), ref.get_check_name()) for ref in refs]
    # Authored names are reserved first, so a number never lands on a name the
    # author wrote later in the contract.
    taken = {(target, name) for ref, target, name in keyed if _is_authored_name(ref)}
    seen: dict[tuple[str, str], CheckReference] = {}
    for ref, target, name in keyed:
        earlier = seen.get((target, name))
        if earlier is None:
            seen[(target, name)] = ref
            continue
        if _is_authored_name(ref) or _is_authored_name(earlier):
            raise ValueError(
                f"Two checks on '{target}' are both named '{name}'. "
                "A check name must be unique on its column, or on its schema for schema-level checks, "
                "and must not match the name of a check vowl generates there. Rename one."
            )
        n = 2
        while (target, f"{name}_{n}") in seen or (target, f"{name}_{n}") in taken:
            n += 1
        ref._name_override = f"{name}_{n}"
        seen[(target, ref._name_override)] = ref


def _quality_check_type(rule: Mapping[str, Any]) -> str:
    """Return a quality rule's ``type``, defaulting the way ODCS does where it matters.

    ODCS defaults ``type`` to ``library``, so a rule with a ``metric``, or the
    ODCS v3.0.2 ``rule`` field, and no ``type`` is a library check. A rule
    without either keeps the older ``sql`` default, so untyped ``query`` rules
    still run as SQL.
    """
    if "type" in rule:
        return rule["type"]
    return "library" if ("metric" in rule or "rule" in rule) else "sql"


_CUSTOM_SQL_NEEDS_STRING = "Custom check with engine 'sql' needs a string implementation (the SQL query)."


def _is_custom_sql(check_type: str, rule: Mapping[str, Any]) -> bool:
    """Whether a quality rule is ``type: custom`` with ``engine: sql``, which runs as a SQL check."""
    return check_type == "custom" and rule.get("engine") == "sql"


def _unsupported_library_message(rule: Mapping[str, Any], level: str, supported: Any) -> str:
    """Explain why a library rule has no check, naming a v3.0.2 ``rule`` when that is the cause."""
    metric = rule.get("metric")
    if metric is None and "rule" in rule:
        return (
            f"ODCS v3.0.2 `rule: '{rule['rule']}'` is not supported. Use `metric:` (ODCS v3.1+). "
            f"Supported {level}-level metrics: {', '.join(sorted(supported))}"
        )
    return f"Unsupported library metric '{metric}' at {level} level. Supported {level}-level metrics: {', '.join(sorted(supported))}"


@dataclass(frozen=True)
class ResolvedRef:
    """A resolved foreign-key reference endpoint.

    Attributes:
        schema_name: ODCS ``name`` of the target schema. Doubles as the table
            name emitted in generated SQL and as the caller-supplied adapter key.
        columns: ODCS ``name`` of each target property, in reference order.
        external: True when resolved from an external contract file.
        target_unique: True when every target column is declared ``unique`` or
            ``primaryKey`` (used only to warn about ambiguous FK targets).
    """

    schema_name: str
    columns: list[str] = field(default_factory=list)
    external: bool = False
    target_unique: bool = False


class Contract:
    """
    Represents a data quality contract that defines validation rules and schema expectations.

    A Contract encapsulates the validation logic defined in a contract file and provides
    methods to extract SQL checks, table names, and metadata for data quality validation.

    Contracts are always validated against their ODCS apiVersion schema on creation
    using jsonschema validation.

    Attributes:
        contract_data (Dict[str, Any]): The parsed contract data from YAML or JSON
    """

    def __init__(self, contract_data: dict[str, Any], *, origin: str | None = None, _build_checks: bool = True):
        self.contract_data: DataContract = contract_data
        # Retrieval location this contract was loaded from (local path, http(s)
        # URL, or s3 URI); None when constructed directly from an in-memory dict.
        # Relative external references (e.g. a foreign key pointing at
        # ``warehouse.yaml#/...``) are resolved against this per RFC 3986 §5.
        self._origin: str | None = origin
        # External contracts loaded to resolve cross-file references, cached by
        # the raw file reference string as written in this contract.
        self._external_cache: dict[str, Contract] = {}
        # The check references, built once (see get_check_references_by_schema).
        self._check_refs: dict[str, list[CheckReference]] | None = None

        # Validate on construction using jsonschema
        api_version = contract_data.get("apiVersion")
        if not api_version:
            raise ValueError(
                f"Contract does not specify an apiVersion. Supported versions: {', '.join(SUPPORTED_VERSIONS)}"
            )
        validate_contract(contract_data, api_version)
        if not _build_checks:
            # Loaded only to resolve another contract's foreign key, which reads
            # just its schema and properties. Building its checks would follow
            # its own references too, and loop when two contracts point at
            # each other.
            return
        _reject_duplicate_check_names(contract_data)
        # Builds every check now, so a clash between check names (authored or
        # generated) fails when the contract loads, not mid-run. The result is
        # kept, so the run does not build them again.
        self.get_check_references_by_schema()

    @property
    def origin(self) -> str | None:
        """The location this contract was loaded from, or None for in-memory data."""
        return self._origin

    @classmethod
    def _fetch_from_http_url(cls, url: str) -> str:
        """
        Fetch a contract file from an HTTP(S) URL.

        Supports formats:
        - github.com/user/repo/blob/branch/path/file.yaml
        - raw.githubusercontent.com/user/repo/branch/path/file.yaml

        Args:
            url: HTTP(S) URL to the file

        Returns:
            File content as string

        Raises:
            ImportError: If requests is not installed
            IOError: If there's an error fetching the file
        """
        try:
            import requests
        except ImportError:
            raise ImportError(
                "The 'requests' package is required to load contracts from HTTP URLs. "
                "It is included in base installation; please reinstall vowl "
                "or verify your Python environment."
            ) from None

        # Convert blob URLs to raw URLs
        raw_url = url
        parsed = urlparse(url)
        hostname = parsed.hostname or ""
        if (hostname == "github.com" or hostname.endswith(".github.com")) and "/blob/" in parsed.path:
            raw_url = url.replace("github.com", "raw.githubusercontent.com").replace("/blob/", "/")
        elif (hostname == "gitlab.com" or hostname.endswith(".gitlab.com")) and "/-/blob/" in parsed.path:
            raw_url = url.replace("/-/blob/", "/-/raw/")

        # SSRF protection: validate the target (and every redirect hop) resolves
        # to a public address before we send a request to it, then pin the
        # connection to that validated IP so a DNS-rebinding attacker cannot swap
        # in an internal address between the check and the request. Redirects are
        # followed manually so an attacker-controlled 3xx cannot bounce us to an
        # internal host or the cloud metadata endpoint.
        try:
            current_url = raw_url
            for _ in range(_MAX_HTTP_REDIRECTS + 1):
                pin_host, pin_ip = _validate_public_http_url(current_url)
                with _pinned_dns(pin_host, pin_ip):
                    response = requests.get(current_url, timeout=30, allow_redirects=False)
                if response.is_redirect or response.is_permanent_redirect:
                    location = response.headers.get("Location")
                    if not location:
                        break
                    current_url = urljoin(current_url, location)
                    continue
                response.raise_for_status()
                return response.text
            raise OSError(f"Too many redirects fetching contract from URL {url}")
        except ContractURLError:
            raise
        except requests.RequestException as e:
            raise OSError(f"Error fetching contract from URL {url}: {e}") from e

    @classmethod
    def _fetch_from_s3_uri(cls, s3_path: str) -> str:
        """
        Fetch a file from S3.

        Supports formats:
        - s3://bucket-name/path/to/file.yaml

        Args:
            s3_path: S3 URI to the file

        Returns:
            File content as string

        Raises:
            ImportError: If boto3 is not installed
            IOError: If there's an error fetching the file
        """
        try:
            import boto3
        except ImportError:
            raise ImportError(
                "The 'boto3' package is required to load contracts from S3. "
                "It is included in base installation; please reinstall vowl "
                "or verify your Python environment."
            ) from None

        # Parse S3 path
        match = re.match(r"s3://([^/]+)/(.+)", s3_path)
        if not match:
            raise ValueError(f"Invalid S3 path format: {s3_path}")

        bucket_name = match.group(1)
        object_key = match.group(2)

        try:
            s3_client = boto3.client("s3")
            response = s3_client.get_object(Bucket=bucket_name, Key=object_key)
            return response["Body"].read().decode("utf-8")
        except Exception as e:
            raise OSError(f"Error fetching contract from S3 {s3_path}: {e}") from e

    @classmethod
    def load(cls, contract_file_path: str, *, _build_checks: bool = True) -> "Contract":
        """
        Create a Contract instance from a local path or remote URI.

        The contract is automatically validated against its ODCS apiVersion schema
        using jsonschema validation.

        Supports loading from:
        - Local file paths
        - HTTP(S) URLs (e.g., https://github.com/user/repo/blob/main/contract.yaml)
        - S3 URIs (e.g., s3://bucket-name/path/to/contract.yaml)

        Args:
            contract_file_path: Path/URL/URI to the contract file (YAML or JSON)

        Returns:
            Contract instance with validated data

        Raises:
            FileNotFoundError: If the local contract file doesn't exist
            yaml.YAMLError: If the contract YAML/JSON content is malformed
            IOError: If there's an error reading/fetching the file
            ValueError: If the contract file is empty or missing apiVersion
            jsonschema.ValidationError: If the contract data is invalid
            ImportError: If required packages (requests/boto3) are not installed
        """
        # Determine the source type and fetch content. ``origin`` records the
        # retrieval location so relative external references resolve against it.
        contract_content = None
        origin: str | None = None

        # Check if it's an S3 path
        if contract_file_path.startswith("s3://"):
            contract_content = cls._fetch_from_s3_uri(contract_file_path)
            origin = contract_file_path
        # Check if it's an HTTP(S) URL
        elif contract_file_path.startswith(("http://", "https://")):
            contract_content = cls._fetch_from_http_url(contract_file_path)
            origin = contract_file_path
        # Otherwise, treat as local file path
        else:
            if not os.path.exists(contract_file_path):
                raise FileNotFoundError(f"Contract file not found: {contract_file_path}")

            try:
                with open(contract_file_path, encoding="utf-8") as yaml_file:
                    contract_content = yaml_file.read()
            except Exception as file_reading_error:
                raise OSError(f"Error reading {contract_file_path}: {file_reading_error}") from file_reading_error
            origin = os.path.abspath(contract_file_path)

        # Parse contract content (YAML parser also accepts JSON)
        try:
            contract_data = yaml.safe_load(contract_content)
            if not contract_data:
                raise ValueError(f"Contract file is empty: {contract_file_path}")
        except yaml.YAMLError as yaml_parsing_error:
            raise yaml.YAMLError(
                f"Invalid contract YAML/JSON in {contract_file_path}: {yaml_parsing_error}"
            ) from yaml_parsing_error

        return cls(contract_data, origin=origin, _build_checks=_build_checks)

    def get_schema_properties(self) -> dict[str, Any]:
        """
        Returns the entire dictionary of properties for the first schema entry.
        This includes name, data_domain_name, and any other custom properties.
        """
        if self.contract_data and "schema" in self.contract_data and self.contract_data["schema"]:
            return self.contract_data["schema"][0]
        return {}

    def get_version(self) -> str | None:
        """Returns the version from the contract's metadata."""
        return self.contract_data.get("version")

    def get_metadata(self) -> dict[str, Any]:
        """
        Extract metadata information from the contract.

        Returns:
            Dictionary containing contract metadata (kind, version, etc.)
        """
        metadata_field_names = ["kind", "apiVersion", "version", "status", "id", "description"]
        return {field_name: self.contract_data.get(field_name) for field_name in metadata_field_names}

    def get_api_version(self) -> str:
        """
        Returns the ODCS API version from the contract.

        Returns:
            The API version string (e.g., "v3.1.0")
        """
        return self.contract_data.get("apiVersion", "")

    def resolve(self, jsonpath: str) -> Any:
        """
        Resolve a JSONPath expression against the contract data.

        Args:
            jsonpath: A JSONPath expression (e.g., "$.schema[0].name")

        Returns:
            The resolved value, or None if not found.

        Example:
            >>> contract.resolve("$.schema[0].name")
            "hdb_resale_prices"
            >>> contract.resolve("$.schema[0].properties[2].logicalType")
            "integer"
        """
        try:
            expr = jsonpath_parse(jsonpath)
            matches = expr.find(self.contract_data)

            if len(matches) == 0:
                return None

            if len(matches) > 1:
                warnings.warn(
                    f"JSONPath '{jsonpath}' matched {len(matches)} elements (expected 1)",
                    UserWarning,
                    stacklevel=2,
                )

            # Return first match's value
            return matches[0].value
        except Exception as e:
            warnings.warn(
                f"Error resolving JSONPath '{jsonpath}': {e}",
                UserWarning,
                stacklevel=2,
            )
            return None

    def resolve_parent(self, jsonpath: str, levels: int = 1) -> str:
        """
        Get parent path by removing N segments from the end.

        Args:
            jsonpath: The JSONPath to get parent of.
            levels: Number of path segments to remove (default 1).

        Returns:
            Parent JSONPath string.

        Example:
            >>> contract.resolve_parent("$.schema[0].properties[2].quality[0]", 1)
            "$.schema[0].properties[2]"
            >>> contract.resolve_parent("$.schema[0].properties[2].quality[0]", 2)
            "$.schema[0]"
        """
        # Simple string-based approach: split by '.' and '[', remove levels
        # $.schema[0].properties[2].quality[0]
        # Split into segments: ['$', 'schema[0]', 'properties[2]', 'quality[0]']

        # Handle the path by splitting on '.' but keeping array indices
        parts = []
        current = ""
        for char in jsonpath:
            if char == "." and current:
                parts.append(current)
                current = ""
            else:
                current += char
        if current:
            parts.append(current)

        # Remove 'levels' number of segments from end
        # Each "level" is one segment (e.g., "quality[0]" or "properties[2]")
        if levels >= len(parts):
            return "$"

        remaining = parts[:-levels]
        return ".".join(remaining)

    # ------------------------------------------------------------------
    # Foreign-key / relationship reference resolution
    # ------------------------------------------------------------------

    def resolve_reference(self, ref: str | list[str]) -> ResolvedRef:
        """Resolve a foreign-key reference endpoint to its target schema/columns.

        Accepts a single reference string or a list of strings (a composite
        key). Every entry of a composite reference must resolve to a property in
        the *same* target schema; resolved columns preserve reference order.

        Three notations are supported:
          * Shorthand ``object.property`` — resolved by schema/property ``name``.
          * Fully-qualified ``/schema/<id>/properties/<id>`` — matched by ``id``,
            returning the target's ``name``.
          * External ``file.yaml#/schema/<id>/properties/<id>`` — the file is
            loaded (relative to this contract's origin, SSRF-guarded) and the
            fragment resolved within it.

        Raises:
            ValueError: If the reference is malformed, unsupported (e.g. a nested
                or array target), spans multiple target schemas, or cannot be
                resolved to a declared schema/property.
        """
        if isinstance(ref, list):
            if not ref:
                raise ValueError("relationship reference list is empty")
            resolved = [self._resolve_single_reference(entry) for entry in ref]
            schema_names = {r.schema_name for r in resolved}
            if len(schema_names) != 1:
                raise ValueError(f"composite foreign key spans multiple target schemas: {sorted(schema_names)}")
            columns: list[str] = []
            for r in resolved:
                columns.extend(r.columns)
            return ResolvedRef(
                schema_name=resolved[0].schema_name,
                columns=columns,
                external=any(r.external for r in resolved),
                target_unique=all(r.target_unique for r in resolved),
            )
        return self._resolve_single_reference(ref)

    def _resolve_single_reference(self, ref: str) -> ResolvedRef:
        if not isinstance(ref, str) or not ref:
            raise ValueError(f"relationship reference must be a non-empty string, got: {ref!r}")

        external_match = _EXTERNAL_REF_RE.match(ref)
        if external_match:
            file_part, fragment = external_match.group(1), external_match.group(2)
            external = self._load_external(file_part)
            inner = external._resolve_single_reference(fragment)
            return ResolvedRef(
                schema_name=inner.schema_name,
                columns=inner.columns,
                external=True,
                target_unique=inner.target_unique,
            )

        if _SHORTHAND_REF_RE.match(ref):
            return self._resolve_shorthand(ref)

        # Anything else is treated as a fully-qualified reference.
        return self._resolve_fqn(ref)

    def _resolve_shorthand(self, ref: str) -> ResolvedRef:
        segments = ref.split(".")
        if len(segments) != 2:
            # object.property is the only supported shape; deeper paths address
            # nested/array structures which are not yet supported.
            raise ValueError(f"nested/array relationship targets are not yet supported: '{ref}'")
        schema_name, prop_name = segments
        schema = self._find_schema_by("name", schema_name)
        if schema is None:
            raise ValueError(f"relationship target schema '{schema_name}' not found (from '{ref}')")
        prop = self._find_property_by(schema, "name", prop_name)
        if prop is None:
            raise ValueError(f"relationship target property '{ref}' not found")
        return ResolvedRef(
            schema_name=schema_name,
            columns=[prop_name],
            target_unique=bool(prop.get("unique") or prop.get("primaryKey")),
        )

    def _resolve_fqn(self, ref: str) -> ResolvedRef:
        parts = [p for p in ref.split("/") if p != ""]
        # Expect: <section> <schema-id> "properties" <property-id>
        if len(parts) < 4 or parts[0] not in ("schema", "schemas") or parts[2] != "properties":
            raise ValueError(f"unrecognized relationship reference '{ref}'")
        if len(parts) > 4:
            raise ValueError(f"nested/array relationship targets are not yet supported: '{ref}'")
        schema_id, prop_id = parts[1], parts[3]
        schema = self._find_schema_by("id", schema_id)
        if schema is None:
            raise ValueError(f"relationship target schema id '{schema_id}' not found (from '{ref}')")
        prop = self._find_property_by(schema, "id", prop_id)
        if prop is None:
            raise ValueError(f"relationship target property '{ref}' not found")
        schema_name = schema.get("name")
        prop_name = prop.get("name")
        if not schema_name or not prop_name:
            raise ValueError(f"relationship target '{ref}' resolved to an element without a name")
        return ResolvedRef(
            schema_name=schema_name,
            columns=[prop_name],
            target_unique=bool(prop.get("unique") or prop.get("primaryKey")),
        )

    def _find_schema_by(self, key: str, value: str) -> dict[str, Any] | None:
        for schema in self.contract_data.get("schema", []) or []:
            if schema.get(key) == value:
                return schema
        return None

    @staticmethod
    def _find_property_by(schema: dict[str, Any], key: str, value: str) -> dict[str, Any] | None:
        for prop in schema.get("properties", []) or []:
            if prop.get(key) == value:
                return prop
        return None

    def _load_external(self, file_ref: str) -> "Contract":
        """Load an external contract referenced from this one.

        The reference is resolved against this contract's ``origin`` (RFC 3986
        §5 base-URI resolution) and loaded via :meth:`load`, so the existing
        SSRF guards on the HTTP path apply. Results are cached per raw reference.

        Raises:
            ValueError: If this contract has no origin (was built from in-memory
                data), or the external contract cannot be loaded.
        """
        if file_ref in self._external_cache:
            return self._external_cache[file_ref]

        parsed = urlparse(file_ref)
        if parsed.scheme in ("http", "https", "s3"):
            location = file_ref  # absolute URL or s3 URI, used as is
        elif self._origin is None:
            raise ValueError(
                f"cannot resolve external reference '{file_ref}': contract has no origin (loaded from in-memory data)"
            )
        elif self._origin.startswith(("http://", "https://")):
            location = urljoin(self._origin, file_ref)
        elif self._origin.startswith("s3://"):
            # urljoin does not know the s3 scheme and would return file_ref
            # unchanged, so join the sibling key with posixpath instead.
            origin = urlparse(self._origin)
            key = posixpath.normpath(posixpath.join(posixpath.dirname(origin.path) or "/", file_ref))
            location = f"s3://{origin.netloc}/{key.lstrip('/')}"
        else:
            location = os.path.normpath(os.path.join(os.path.dirname(self._origin), file_ref))

        try:
            external = Contract.load(location, _build_checks=False)
        except Exception as exc:
            raise ValueError(f"could not load external contract '{file_ref}': {exc}") from exc

        self._external_cache[file_ref] = external
        return external

    def get_check_references_by_schema(
        self,
    ) -> dict[str, list["CheckReference"]]:
        """
        Extract check references grouped by schema name.

        Returns CheckReference objects that maintain context for navigating
        back to related contract elements.

        Auto-generated checks are always included and run first:
        - Type checks: for columns with logicalType (integer, number, boolean, date, timestamp, time)
        - Required checks: for columns with required: true (validates no NULLs)
        - Unique checks: for columns with unique: true (validates uniqueness)
        - Primary key checks: for columns with primaryKey: true (validates unique + not null)
        - Enum checks: for columns with enum (validates values are in the allowed set)
        - Foreign key checks: for property- or schema-level relationships of
          type foreignKey (validates every non-null key exists in the target)

        The references are built once per contract and reused. Each call
        returns new lists, so changing them does not change the contract.

        Returns:
            Dict mapping schema names to lists of CheckReference objects.

        Raises:
            ValueError: When two checks on one target share a name the author
                wrote (see :func:`_number_clashing_names`).

        Example:
            >>> contract = Contract.load("my_contract.yaml")
            >>> refs_by_schema = contract.get_check_references_by_schema()
            >>> for schema_name, refs in refs_by_schema.items():
            ...     for ref in refs:
            ...         print(f"{ref.get_check().get('name')}: {ref.get_logical_type()}")
        """
        if self._check_refs is None:
            self._check_refs = self._build_check_references()
        return {schema: list(refs) for schema, refs in self._check_refs.items()}

    def _build_check_references(self) -> dict[str, list["CheckReference"]]:
        """Build every check reference of the contract, grouped by schema name."""
        from .check_reference import (
            LOGICAL_TYPE_TO_SQL,
            ArrayItemsCheckReference,
            CheckReference,
            CompositePrimaryKeyCheckReference,
            DeclaredColumnExistsCheckReference,
            EnumCheckReference,
            LogicalTypeCheckReference,
            LogicalTypeOptionsCheckReference,
            PrimaryKeyCheckReference,
            PropertyForeignKeyCheckReference,
            RequiredCheckReference,
            SchemaForeignKeyCheckReference,
            SQLColumnCheckReference,
            SQLTableCheckReference,
            UniqueCheckReference,
        )
        from .check_reference_custom import (
            CustomColumnCheckReference,
            CustomTableCheckReference,
        )
        from .check_reference_library_metrics import (
            LIBRARY_COLUMN_METRICS,
            LIBRARY_TABLE_METRICS,
        )
        from .check_reference_sql import _CustomSQLColumnCheckReference, _CustomSQLTableCheckReference
        from .check_reference_unsupported import (
            UnsupportedColumnCheckReference,
            UnsupportedTableCheckReference,
        )

        TABLE_CHECK_TYPES = {
            "sql": SQLTableCheckReference,
            "custom": CustomTableCheckReference,
        }
        COLUMN_CHECK_TYPES = {
            "sql": SQLColumnCheckReference,
            "custom": CustomColumnCheckReference,
        }

        refs_by_schema: dict[str, list[CheckReference]] = {}

        schema_list = self.contract_data.get("schema", [])
        for schema_idx, schema_obj in enumerate(schema_list):
            schema_name = schema_obj.get("name")
            if not schema_name:
                continue

            refs_by_schema[schema_name] = []

            # Auto-generated checks from property attributes (run first)
            properties = schema_obj.get("properties", [])
            # ODCS: all primaryKey columns together form one key. A single
            # column keeps its per-column check, two or more get one
            # composite check after the property loop.
            pk_columns = primary_key_columns(properties or [])
            for prop_idx, prop in enumerate(properties):
                prop_path = f"$.schema[{schema_idx}].properties[{prop_idx}]"
                prop_name = prop.get("name", f"property[{prop_idx}]")

                # Column existence checks for all declared properties.
                if prop.get("name"):
                    refs_by_schema[schema_name].append(DeclaredColumnExistsCheckReference(self, prop_path))

                # Type checks for columns with logicalType
                logical_type = prop.get("logicalType")
                if logical_type:
                    if logical_type in LOGICAL_TYPE_TO_SQL:
                        refs_by_schema[schema_name].append(LogicalTypeCheckReference(self, prop_path))
                    elif logical_type != "array":
                        # string / object have no SQL type check. `array` is
                        # intentionally silent: it emits no standalone cast
                        # check but enables the array option/items checks below
                        # (the metadata gate), so it is expected, not a gap.
                        warnings.warn(
                            f"No type check generated for '{prop_name}' with logicalType '{logical_type}': "
                            f"type checks only supported for {', '.join(sorted(LOGICAL_TYPE_TO_SQL.keys()))}",
                            UserWarning,
                            stacklevel=2,
                        )

                # LogicalTypeOptions checks
                logical_type_options = prop.get("logicalTypeOptions")
                if logical_type_options:
                    for option_key, option_value in logical_type_options.items():
                        if option_value is not None:
                            option_path = f"{prop_path}.logicalTypeOptions.{option_key}"
                            # Metadata gate: array-cardinality options generate
                            # ARRAY_LENGTH/ARRAY_DISTINCT SQL that is only valid
                            # on a genuine array column. Emit them only when the
                            # property declares logicalType: array; otherwise
                            # degrade to an unsupported check rather than build
                            # SQL that would error against a scalar column.
                            if (
                                option_key in LogicalTypeOptionsCheckReference.ARRAY_OPTION_KEYS
                                and logical_type != "array"
                            ):
                                refs_by_schema[schema_name].append(
                                    UnsupportedColumnCheckReference(
                                        self,
                                        option_path,
                                        f"logicalTypeOptions '{option_key}' requires logicalType: array",
                                    )
                                )
                                continue
                            try:
                                refs_by_schema[schema_name].append(
                                    LogicalTypeOptionsCheckReference(self, prop_path, option_key, option_value)
                                )
                            except ValueError as exc:
                                refs_by_schema[schema_name].append(
                                    UnsupportedColumnCheckReference(self, option_path, str(exc))
                                )

                # Array element (items) checks. `items` describes the element
                # schema of an array column; each element sub-check maps to one
                # ArrayItemsCheckReference. Gated on logicalType: array — items
                # on a non-array property degrades to a single unsupported check.
                items = prop.get("items")
                if isinstance(items, dict):
                    items_path = f"{prop_path}.items"
                    if logical_type != "array":
                        refs_by_schema[schema_name].append(
                            UnsupportedColumnCheckReference(
                                self, items_path, "items validation requires logicalType: array"
                            )
                        )
                    else:
                        # Build one (kind, sub_path, kwargs) spec per element
                        # sub-check, then construct each — degrading to an
                        # unsupported check when the items schema is unactionable.
                        item_specs: list[tuple[str, str, dict[str, object]]] = []
                        if items.get("logicalType"):
                            item_specs.append(("logicalType", f"{items_path}.logicalType", {}))
                        item_options = items.get("logicalTypeOptions")
                        if isinstance(item_options, dict):
                            for item_key, item_value in item_options.items():
                                if item_value is not None:
                                    item_specs.append(
                                        (
                                            "option",
                                            f"{items_path}.logicalTypeOptions.{item_key}",
                                            {"option_key": item_key},
                                        )
                                    )
                        if items.get("enum"):
                            item_specs.append(("enum", f"{items_path}.enum", {}))

                        for kind, sub_path, kwargs in item_specs:
                            try:
                                refs_by_schema[schema_name].append(
                                    ArrayItemsCheckReference(self, prop_path, kind=kind, **kwargs)
                                )
                            except ValueError as exc:
                                refs_by_schema[schema_name].append(
                                    UnsupportedColumnCheckReference(self, sub_path, str(exc))
                                )

                # Enum (allowed value set) checks for columns with enum
                if prop.get("enum"):
                    try:
                        refs_by_schema[schema_name].append(EnumCheckReference(self, prop_path))
                    except ValueError as exc:
                        refs_by_schema[schema_name].append(
                            UnsupportedColumnCheckReference(self, f"{prop_path}.enum", str(exc))
                        )

                # Required checks for columns with required: true
                if prop.get("required") is True:
                    refs_by_schema[schema_name].append(RequiredCheckReference(self, prop_path))

                # Unique checks for columns with unique: true
                if prop.get("unique") is True:
                    refs_by_schema[schema_name].append(UniqueCheckReference(self, prop_path))

                # Primary key checks for columns with primaryKey: true
                if prop.get("primaryKey") is True and len(pk_columns) < 2:
                    refs_by_schema[schema_name].append(PrimaryKeyCheckReference(self, prop_path))

                # Property-level relationships (foreign keys)
                for rel_idx, _rel in enumerate(prop.get("relationships", []) or []):
                    rel_path = f"{prop_path}.relationships[{rel_idx}]"
                    try:
                        refs_by_schema[schema_name].append(PropertyForeignKeyCheckReference(self, prop_path, rel_idx))
                    except ValueError as exc:
                        refs_by_schema[schema_name].append(UnsupportedColumnCheckReference(self, rel_path, str(exc)))

            if len(pk_columns) >= 2:
                pk_path = f"$.schema[{schema_idx}].primaryKey"
                try:
                    refs_by_schema[schema_name].append(CompositePrimaryKeyCheckReference(self, schema_idx, pk_columns))
                except ValueError as exc:
                    refs_by_schema[schema_name].append(UnsupportedTableCheckReference(self, pk_path, str(exc)))

            # Schema-level relationships (foreign keys)
            for rel_idx, _rel in enumerate(schema_obj.get("relationships", []) or []):
                rel_path = f"$.schema[{schema_idx}].relationships[{rel_idx}]"
                try:
                    refs_by_schema[schema_name].append(SchemaForeignKeyCheckReference(self, schema_idx, rel_idx))
                except ValueError as exc:
                    refs_by_schema[schema_name].append(UnsupportedTableCheckReference(self, rel_path, str(exc)))

            # Table-level checks
            table_quality = schema_obj.get("quality", [])
            for qual_idx in range(len(table_quality)):
                check_path = f"$.schema[{schema_idx}].quality[{qual_idx}]"
                check_type = _quality_check_type(table_quality[qual_idx])

                if check_type == "library":
                    metric = table_quality[qual_idx].get("metric")
                    metric_cls = LIBRARY_TABLE_METRICS.get(metric)
                    if metric_cls is None:
                        refs_by_schema[schema_name].append(
                            UnsupportedTableCheckReference(
                                self,
                                check_path,
                                _unsupported_library_message(table_quality[qual_idx], "schema", LIBRARY_TABLE_METRICS),
                            )
                        )
                    else:
                        refs_by_schema[schema_name].append(metric_cls(self, check_path))
                elif _is_custom_sql(check_type, table_quality[qual_idx]):
                    if isinstance(table_quality[qual_idx].get("implementation"), str):
                        refs_by_schema[schema_name].append(_CustomSQLTableCheckReference(self, check_path))
                    else:
                        refs_by_schema[schema_name].append(
                            UnsupportedTableCheckReference(self, check_path, _CUSTOM_SQL_NEEDS_STRING)
                        )
                else:
                    table_cls = TABLE_CHECK_TYPES.get(check_type)
                    if table_cls is None:
                        refs_by_schema[schema_name].append(
                            UnsupportedTableCheckReference(
                                self,
                                check_path,
                                f"Unsupported check type '{check_type}'. "
                                f"Supported types: {', '.join(sorted(TABLE_CHECK_TYPES | {'library': None}))}",
                            )
                        )
                    else:
                        refs_by_schema[schema_name].append(table_cls(self, check_path))

            # Column-level checks
            properties = schema_obj.get("properties", [])
            for prop_idx, prop in enumerate(properties):
                prop_path = f"$.schema[{schema_idx}].properties[{prop_idx}]"
                prop_quality = prop.get("quality", [])
                for qual_idx in range(len(prop_quality)):
                    check_path = f"$.schema[{schema_idx}].properties[{prop_idx}].quality[{qual_idx}]"
                    check_type = _quality_check_type(prop_quality[qual_idx])

                    if check_type == "library":
                        metric = prop_quality[qual_idx].get("metric")
                        metric_cls = LIBRARY_COLUMN_METRICS.get(metric)
                        if metric_cls is None:
                            refs_by_schema[schema_name].append(
                                UnsupportedColumnCheckReference(
                                    self,
                                    check_path,
                                    _unsupported_library_message(
                                        prop_quality[qual_idx], "property", LIBRARY_COLUMN_METRICS
                                    ),
                                )
                            )
                        else:
                            refs_by_schema[schema_name].append(metric_cls(self, check_path, prop_path))
                    elif _is_custom_sql(check_type, prop_quality[qual_idx]):
                        if isinstance(prop_quality[qual_idx].get("implementation"), str):
                            refs_by_schema[schema_name].append(_CustomSQLColumnCheckReference(self, check_path))
                        else:
                            refs_by_schema[schema_name].append(
                                UnsupportedColumnCheckReference(self, check_path, _CUSTOM_SQL_NEEDS_STRING)
                            )
                    else:
                        col_cls = COLUMN_CHECK_TYPES.get(check_type)
                        if col_cls is None:
                            refs_by_schema[schema_name].append(
                                UnsupportedColumnCheckReference(
                                    self,
                                    check_path,
                                    f"Unsupported check type '{check_type}'. "
                                    f"Supported types: {', '.join(sorted(COLUMN_CHECK_TYPES | {'library': None}))}",
                                )
                            )
                        else:
                            refs_by_schema[schema_name].append(col_cls(self, check_path))

        for refs in refs_by_schema.values():
            _number_clashing_names(refs)
        return refs_by_schema

    def get_servers(self) -> list[Server]:
        """
        Get all servers defined in the contract.

        Returns:
            List of Server dicts.
        """
        return self.contract_data.get("servers", [])

    def get_server(self, server_name: str | None = None) -> Server:
        """
        Get a server configuration from the contract.

        Looks up by the ``server`` field (the ODCS server identifier),
        falling back to matching ``environment`` if no ``server`` field
        matches.  Returns the first server when called with no arguments.

        Args:
            server_name: Server identifier or environment name to look up.
                If None, returns the first server.

        Returns:
            A Server dict with keys like ``server``, ``type``,
            ``environment``, ``description``, etc.

        Raises:
            ValueError: If no servers are defined or no server matches.

        Example:
            >>> contract = Contract.load("contract.yaml")
            >>> server = contract.get_server("uat-db")
            >>> server["server"]
            'uat-db'
            >>> server["type"]
            'postgres'
        """
        servers = self.get_servers()
        if not servers:
            raise ValueError("No servers defined in the contract. Add a 'servers' section to your contract YAML.")

        if server_name is None:
            return servers[0]

        # Primary: match on the 'server' identifier field
        for server in servers:
            if server.get("server") == server_name:
                return server

        # Fallback: match on 'environment'
        for server in servers:
            if server.get("environment") == server_name:
                return server

        available = [s.get("server", "<unnamed>") for s in servers]
        raise ValueError(f"No server found matching '{server_name}'. Available servers: {available}")

    def get_schema_names(self) -> list[str]:
        """
        Get the names of all schemas defined in the contract.

        Returns:
            List of schema names

        Example:
            >>> contract.get_schema_names()
            ['orders', 'products', 'customers']
        """
        schema_list = self.contract_data.get("schema", [])
        return [s.get("name") for s in schema_list if s.get("name")]

    def get_relationship_target_schema_names(self) -> set[str]:
        """Resolve the target schema ``name`` of every foreign-key relationship.

        Walks property-level and schema-level ``relationships`` and resolves each
        ``to`` reference to its target schema ``name`` (via
        :meth:`resolve_reference`). This includes targets defined in *other*
        contract files (external references), which are not returned by
        :meth:`get_schema_names`.

        Resolution errors are swallowed: a reference that cannot be resolved
        (missing target, unloadable external file, unsupported shape) is simply
        omitted rather than raising. The result is therefore a best-effort set of
        the schema names an adapter may legitimately be keyed under, used to
        distinguish a cross-file FK target from a mistyped adapter key.

        Returns:
            Set of resolved target schema names. Empty if the contract declares
            no relationships or none resolve.
        """
        targets: set[str] = set()
        for schema_obj in self.contract_data.get("schema", []):
            for prop in schema_obj.get("properties", []) or []:
                for rel in prop.get("relationships", []) or []:
                    to = rel.get("to")
                    if to is None:
                        continue
                    try:
                        targets.add(self.resolve_reference(to).schema_name)
                    except ValueError:
                        continue
            for rel in schema_obj.get("relationships", []) or []:
                to = rel.get("to")
                if to is None:
                    continue
                try:
                    targets.add(self.resolve_reference(to).schema_name)
                except ValueError:
                    continue
        return targets
