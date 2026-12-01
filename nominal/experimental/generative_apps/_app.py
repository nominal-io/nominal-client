from __future__ import annotations

import io
import re
import tarfile
from dataclasses import dataclass, field
from typing import Protocol, Self, Sequence

from nominal.core import NominalClient
from nominal.core._clientsbunch import HasScoutParams
from nominal.core._utils.api_tools import HasRid, RefreshableGrpcMixin
from nominal.core._utils.grpc_tools import translate_grpc_errors
from nominal.core._utils.multipart import _put_multipart_upload_to
from nominal.core._utils.pagination_tools import DEFAULT_PAGE_SIZE, paginate_grpc
from nominal.exceptions import NominalError
from nominal.protos.nova.v1 import app_pb2, app_pb2_grpc, app_version_pb2, app_version_pb2_grpc
from nominal.protos.uploads.v1 import uploads_pb2, uploads_pb2_grpc
from nominal.ts import IntegralNanosecondsUTC

# The tag rule the app version service enforces.
_TAG_PATTERN = re.compile(r"[a-z0-9][a-z0-9._-]{0,127}")


@dataclass(frozen=True)
class GenerativeAppVersion:
    """One immutable bundle of a generative app, identified within its app by tag."""

    rid: str
    app_rid: str
    tag: str
    created_at: IntegralNanosecondsUTC

    @classmethod
    def _from_proto(cls, version: app_version_pb2.AppVersion) -> Self:
        # The service has two kinds of app version: signed bundles and sandboxed bundles. A generative app
        # version is a sandboxed bundle. This module publishes only sandboxed versions and deliberately has
        # no trust field, so callers never have to think about the difference.
        # Every level in the API's enum is still handled here: anything other than sandboxed is refused by
        # name, because a GenerativeAppVersion could not say what it was.
        match version.trust:
            case app_version_pb2.APP_VERSION_TRUST_SANDBOXED:
                pass
            case app_version_pb2.APP_VERSION_TRUST_SIGNED:
                raise NominalError(
                    f"app version {version.rid!r} (tag {version.tag!r}) was published as a signed bundle; "
                    "nominal.experimental.generative_apps supports only sandboxed generative app versions"
                )
            case unrecognized:
                raise NominalError(
                    f"app version {version.rid!r} (tag {version.tag!r}) has trust level {unrecognized}, which "
                    "this version of the client does not recognize; upgrade nominal to work with it"
                )
        return cls(
            rid=version.rid,
            app_rid=version.app_rid,
            tag=version.tag,
            created_at=version.created_at.ToNanoseconds(),
        )


@dataclass(frozen=True)
class GenerativeApp(HasRid, RefreshableGrpcMixin[app_pb2.App]):
    """A web app hosted by Nominal in a workspace, served from its default version."""

    rid: str
    workspace_rid: str
    name: str
    title: str
    description: str
    default_version_rid: str | None
    _clients: _Clients = field(repr=False)

    class _Clients(HasScoutParams, Protocol):
        @property
        def generative_apps(self) -> app_pb2_grpc.NovaServiceStub: ...
        @property
        def generative_app_versions(self) -> app_version_pb2_grpc.AppVersionServiceStub: ...
        @property
        def upload(self) -> uploads_pb2_grpc.UploadServiceStub: ...

    def _get_latest_api(self) -> app_pb2.App:
        with translate_grpc_errors():
            return self._clients.generative_apps.GetApp(app_pb2.GetAppRequest(app_rid=self.rid)).app

    def publish_html(self, html: str, tag: str, *, source: str | None = None) -> GenerativeAppVersion:
        """Publish a page as a new sandboxed version of this app.

        The page is uploaded to the app's workspace and the version is created from it. The new version
        becomes the app's default unless the app is archived or serves a signed version. Call `refresh` to
        see the app's new default.

        If creating the version fails, the uploaded bundle is left unused and the app's default is unchanged. The
        tag may still be taken, by a version that failed to publish or by one created before a response was lost;
        check `list_versions` before retrying with the same tag.

        Args:
            html: The app's index.html.
            tag: Label for the version, unique among the app's versions: up to 128 lowercase letters, digits,
                ".", "_" and "-", starting with a letter or digit.
            source: Original source the page was built from, stored with the version as source.txt.

        Returns:
            The new version.

        Raises:
            ValueError: If `html` or `source` is empty, or `tag` is not a valid label. Nothing is uploaded.
            NominalAlreadyExistsError: If the app already has a version with this tag.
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
        # It is fixed here rather than an argument so callers have no trust level to choose.
        request = app_version_pb2.CreateAppVersionRequest(
            app_version=app_version_pb2.AppVersion(app_rid=self.rid, tag=tag),
            sandboxed_bundle=app_version_pb2.SandboxedAppBundle(upload_object_key=upload_key),
        )
        with translate_grpc_errors():
            response = self._clients.generative_app_versions.CreateAppVersion(request)
        return GenerativeAppVersion._from_proto(response.app_version)

    def list_versions(self) -> Sequence[GenerativeAppVersion]:
        """List the app's unarchived sandboxed versions, newest first.

        Versions published any other way, such as signed bundles, are left out.
        """

        def factory(page_token: str | None) -> app_version_pb2.SearchAppVersionsRequest:
            return app_version_pb2.SearchAppVersionsRequest(
                app_rid=self.rid, page_size=DEFAULT_PAGE_SIZE, page_token=page_token
            )

        return [
            GenerativeAppVersion._from_proto(version)
            for response in paginate_grpc(
                self._clients.generative_app_versions.SearchAppVersions, request_factory=factory
            )
            for version in response.app_versions
            # The search has no trust filter, and an app can hold signed versions beside its sandboxed
            # ones. Those are skipped rather than converted, since converting one raises and a single
            # signed version would make the whole app impossible to list.
            if version.trust == app_version_pb2.APP_VERSION_TRUST_SANDBOXED
        ]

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
        response = client._clients.generative_apps.GetApp(app_pb2.GetAppRequest(app_rid=rid))
    return GenerativeApp._from_proto(client._clients, response.app)


def _bundle(files: dict[str, str]) -> bytes:
    """Pack files as the strict POSIX ustar archive the app service reads."""
    out = io.BytesIO()
    with tarfile.open(fileobj=out, mode="w", format=tarfile.USTAR_FORMAT) as tar:
        for path, text in files.items():
            data = text.encode("utf-8")
            info = tarfile.TarInfo(path)
            info.size, info.mode, info.mtime = len(data), 0o644, 0
            tar.addfile(info, io.BytesIO(data))
    return out.getvalue()
