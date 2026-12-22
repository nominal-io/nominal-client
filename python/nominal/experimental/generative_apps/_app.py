from __future__ import annotations

import io
import re
import tarfile
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from enum import Enum
from types import MappingProxyType
from typing import Protocol, Self

from nominal.core import NominalClient
from nominal.core._clientsbunch import HasScoutParams
from nominal.core._utils.api_tools import HasRid, RefreshableGrpcMixin, rid_from_instance_or_string
from nominal.core._utils.grpc_tools import translate_grpc_errors
from nominal.core._utils.multipart import _put_multipart_upload_to
from nominal.core._utils.pagination_tools import DEFAULT_PAGE_SIZE, paginate_grpc
from nominal.exceptions import NominalNotFoundError
from nominal.protos.nova.v1 import app_pb2, app_pb2_grpc, app_version_pb2, app_version_pb2_grpc
from nominal.protos.uploads.v1 import uploads_pb2, uploads_pb2_grpc
from nominal.ts import IntegralNanosecondsUTC

# Mirrors the service's own rule for a version tag, so a bad tag is refused before the bundle is uploaded.
_TAG_PATTERN = re.compile(r"[a-z0-9][a-z0-9._-]{0,127}")

# The service's rules for a version's libraries, mirrored for the same reason.
_LIBRARY_NAME_PATTERN = re.compile(r"[a-z0-9][a-z0-9-]{0,63}")
_MAX_LIBRARY_MAJOR_VERSION = 1000
_MAX_LIBRARIES = 32


class GenerativeAppVersionTrust(Enum):
    """How a version's bundle was published.

    This is for inspecting versions. Publishing never asks for it: `GenerativeApp.publish_html` always
    creates a sandboxed version.
    """

    SIGNED = "SIGNED"
    """Published as a signed bundle, outside this module."""
    SANDBOXED = "SANDBOXED"
    """Published unsigned, to be shown only inside a sandboxed frame. Every generative app version is one."""
    UNKNOWN = "UNKNOWN"
    """Unset, or a trust level a newer server sent that this SDK doesn't know."""

    @classmethod
    def _from_proto(cls, value: app_pb2.AppVersionTrust.ValueType) -> GenerativeAppVersionTrust:
        match value:
            case app_pb2.APP_VERSION_TRUST_SIGNED:
                return cls.SIGNED
            case app_pb2.APP_VERSION_TRUST_SANDBOXED:
                return cls.SANDBOXED
            case _:
                return cls.UNKNOWN


@dataclass(frozen=True)
class GenerativeAppVersion(HasRid):
    """One immutable bundle of a generative app, identified within its app by tag."""

    rid: str
    tag: str
    trust: GenerativeAppVersionTrust
    created_at: IntegralNanosecondsUTC
    libraries: Mapping[str, int] = field(hash=False)
    """Major version of each optional library the version loads, by name, in addition to the libraries every app
    gets."""

    @classmethod
    def _from_proto(cls, version: app_version_pb2.AppVersion) -> Self:
        return cls(
            rid=version.rid,
            tag=version.tag,
            trust=GenerativeAppVersionTrust._from_proto(version.trust),
            created_at=version.created_at.ToNanoseconds(),
            libraries=MappingProxyType({library.name: library.major_version for library in version.libraries}),
        )


@dataclass(frozen=True)
class GenerativeApp(HasRid, RefreshableGrpcMixin[app_pb2.App]):
    """A web app hosted by Nominal in a workspace, served from its default version."""

    rid: str
    workspace_rid: str
    name: str
    """URL slug, unique among the workspace's apps and fixed when the app is created."""
    title: str
    """Display name."""
    description: str
    default_version_rid: str | None
    """The version the app serves, or None before its first version is published."""
    _clients: _Clients = field(repr=False)

    class _Clients(HasScoutParams, Protocol):
        @property
        def nova(self) -> app_pb2_grpc.NovaServiceStub: ...
        @property
        def app_version(self) -> app_version_pb2_grpc.AppVersionServiceStub: ...
        @property
        def upload(self) -> uploads_pb2_grpc.UploadServiceStub: ...

    def _get_latest_api(self) -> app_pb2.App:
        with translate_grpc_errors():
            return self._clients.nova.GetApp(app_pb2.GetAppRequest(app_rid=self.rid)).app

    def publish_html(
        self, html: str, tag: str, *, source: str | None = None, libraries: Mapping[str, int] | None = None
    ) -> GenerativeAppVersion:
        """Publish a page as a new sandboxed version of this app.

        The page is uploaded to the app's workspace and the version is created from it. The version is ready
        to serve when this returns. It becomes the app's default version, unless the app is serving a version
        that was not published this way. Call `refresh` to see the app's new default.

        If creating the version fails, the uploaded bundle is left unused and the app's default is unchanged. The
        tag may still be taken, by a version that failed to publish or by one created before a response was lost;
        check `list_versions` before retrying with the same tag.

        Args:
            html: The app's index.html.
            tag: Label for the version, unique among the app's versions: up to 128 lowercase letters, digits,
                ".", "_" and "-", starting with a letter or digit.
            source: Original source the page was built from, stored with the version as source.txt.
            libraries: Optional Nominal-hosted libraries the page uses, as a mapping of library name to major
                version, such as ``{"datetime": 0}``. They load in addition to the libraries every app gets, so
                None and an empty mapping both mean only those. The list is fixed once the version is published.

                **Note:** Whether Nominal hosts a library is not checked when publishing. A version that lists an
                unknown name or major version is created, but shows an error instead of the page.

        Returns:
            The new version.

        Raises:
            ValueError: If ``html`` or ``source`` is empty, ``tag`` is not a valid label, or ``libraries`` has more
                than 32 entries, a malformed name or a major version outside 0 to 1000. Nothing is uploaded.
            NominalAlreadyExistsError: If the app already has a version with this tag.
            NominalFailedPreconditionError: If the app is archived or the service otherwise refuses to create the
                version; the message says why.
            NominalNotFoundError: If the app no longer exists or the user can't edit apps in its workspace.
        """
        if not html:
            raise ValueError("html must be non-empty")
        if source == "":
            raise ValueError("source must be non-empty when given")
        if not _TAG_PATTERN.fullmatch(tag):
            raise ValueError(
                f"tag {tag!r} must be 1 to 128 lowercase letters, digits, '.', '_' or '-', "
                "starting with a letter or digit"
            )
        libraries = libraries or {}
        if len(libraries) > _MAX_LIBRARIES:
            raise ValueError(f"libraries must have at most {_MAX_LIBRARIES} entries, got {len(libraries)}")
        for name, major_version in libraries.items():
            if not _LIBRARY_NAME_PATTERN.fullmatch(name):
                raise ValueError(
                    f"library name {name!r} must be 1 to 64 lowercase letters, digits or '-', "
                    "starting with a letter or digit"
                )
            if not 0 <= major_version <= _MAX_LIBRARY_MAJOR_VERSION:
                raise ValueError(
                    f"library {name!r} major version {major_version} must be between 0 and {_MAX_LIBRARY_MAJOR_VERSION}"
                )
        # Built before the upload because protobuf refuses a major version that isn't an int, such as a bool.
        requested_libraries = [
            app_version_pb2.AppVersionLibrary(name=name, major_version=major_version)
            for name, major_version in libraries.items()
        ]
        files = {"index.html": html} if source is None else {"index.html": html, "source.txt": source}
        upload_key = _put_multipart_upload_to(
            self.workspace_rid,
            io.BytesIO(_bundle(files)),
            "bundle.tar",
            "application/x-tar",
            self._clients.upload,
            header_provider=self._clients.header_provider,
            verify=self._clients.trust_store_path,
            destination=uploads_pb2.UPLOAD_DESTINATION_STANDALONE_OBJECT,
            max_workers=1,
        ).key
        # Always a sandboxed bundle, never a signed one: that is what makes this a generative app version.
        # It is fixed here rather than an argument so callers have no trust level to choose. The version's
        # `trust` field reports it back for anyone inspecting versions.
        request = app_version_pb2.CreateAppVersionRequest(
            app_version=app_version_pb2.AppVersion(app_rid=self.rid, tag=tag),
            sandboxed_bundle=app_version_pb2.SandboxedAppBundle(
                upload_object_key=upload_key, libraries=requested_libraries
            ),
        )
        with translate_grpc_errors():
            response = self._clients.app_version.CreateAppVersion(request)
        return GenerativeAppVersion._from_proto(response.app_version)

    def list_versions(self) -> Sequence[GenerativeAppVersion]:
        """List the app's unarchived versions, newest first.

        An app can also hold versions that were not published as generative apps; each version's `trust`
        says which kind it is.
        """

        def factory(page_token: str | None) -> app_version_pb2.SearchAppVersionsRequest:
            return app_version_pb2.SearchAppVersionsRequest(
                app_rid=self.rid, page_size=DEFAULT_PAGE_SIZE, page_token=page_token
            )

        return [
            GenerativeAppVersion._from_proto(version)
            for response in paginate_grpc(self._clients.app_version.SearchAppVersions, request_factory=factory)
            for version in response.app_versions
        ]

    def stream_file(self, path: str, *, version: GenerativeAppVersion | str | None = None) -> Iterator[bytes]:
        """Stream one file of a published version, such as the page that was passed to `publish_html`.

        A version published by `publish_html` holds "index.html" and, when a source was given, "source.txt".

        With no ``version``, the file is read from the version the app serves now: its default version, looked
        up from the service rather than taken from this object, so a version published after this object was
        fetched is found.

        Nothing is requested until the result is iterated, so the errors below are raised by the first
        iteration. The service refuses a missing version or file before sending any content.

        Args:
            path: The file's path within the version, such as "index.html".
            version: The version to read, or its RID, as returned by `publish_html` or `list_versions`.
                Defaults to the version the app serves now.

        Returns:
            The file's bytes, in order, in chunks of the service's choosing.

        Raises:
            NominalNotFoundError: If the version doesn't exist, isn't being served, has no file at ``path``, or
                the user can't view apps in its workspace. Without ``version``, also if the app has no
                published version or no longer exists.
            NominalInvalidArgumentError: If ``path`` is not a valid path within a version.
        """
        if version is None:
            app = self._get_latest_api()
            if not app.HasField("default_version_rid"):
                raise NominalNotFoundError(f"app {self.rid} has no published version to read")
            version_rid = app.default_version_rid
        else:
            version_rid = rid_from_instance_or_string(version)
        request = app_version_pb2.GetAppVersionFileRequest(app_version_rid=version_rid, path=path)
        with translate_grpc_errors():
            for body in self._clients.app_version.GetAppVersionFile(request):
                yield body.data

    @classmethod
    def _from_proto(cls, clients: _Clients, app: app_pb2.App) -> Self:
        return cls(
            rid=app.rid,
            workspace_rid=app.workspace_rid,
            name=app.name,
            title=app.title,
            description=app.description,
            default_version_rid=app.default_version_rid if app.HasField("default_version_rid") else None,
            _clients=clients,
        )


def get_generative_app(client: NominalClient, rid: str) -> GenerativeApp:
    """Retrieve a generative app by RID.

    Raises:
        NominalNotFoundError: If no app with the given RID exists or it is not accessible to the user.
    """
    with translate_grpc_errors():
        response = client._clients.nova.GetApp(app_pb2.GetAppRequest(app_rid=rid))
    return GenerativeApp._from_proto(client._clients, response.app)


def _bundle(files: dict[str, str]) -> bytes:
    """Pack files as the strict POSIX ustar archive the app service reads."""
    out = io.BytesIO()
    with tarfile.open(fileobj=out, mode="w", format=tarfile.USTAR_FORMAT) as tar:
        for path, text in files.items():
            data = text.encode("utf-8")
            info = tarfile.TarInfo(path)
            info.size = len(data)
            tar.addfile(info, io.BytesIO(data))
    return out.getvalue()
