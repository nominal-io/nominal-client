from __future__ import annotations

import io
import tarfile
from unittest.mock import MagicMock

import pytest
from google.protobuf.timestamp_pb2 import Timestamp

from nominal.core.client import NominalClient
from nominal.exceptions import NominalError
from nominal.experimental.generative_apps import GenerativeApp, GenerativeAppVersion, get_generative_app
from nominal.protos.nova.v1 import app_pb2, app_version_pb2
from nominal.protos.uploads.v1 import uploads_pb2

_APP = "ri.nova.main.app.1"
_WORKSPACE = "ri.authn.main.workspace.2"
_KEY = "2/uploads/bundle.tar"


@pytest.fixture
def uploads(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str | None, bytes]]:
    """Stands in for the object-storage upload, recording each upload's workspace and bytes."""
    uploaded: list[tuple[str | None, bytes]] = []

    def upload(workspace_rid, data, filename, mimetype, upload_client, *, destination, **kwargs):
        assert destination == uploads_pb2.UPLOAD_DESTINATION_STANDALONE_OBJECT
        uploaded.append((workspace_rid, data.read()))
        return MagicMock(key=_KEY)

    monkeypatch.setattr("nominal.experimental.generative_apps._app._put_multipart_upload_to", upload)
    return uploaded


def _app() -> tuple[GenerativeApp, MagicMock]:
    clients = MagicMock()
    clients.generative_app_versions.CreateAppVersion.side_effect = lambda request: (
        app_version_pb2.CreateAppVersionResponse(
            app_version=app_version_pb2.AppVersion(
                rid="ri.nova.main.app-version.3",
                app_rid=request.app_version.app_rid,
                tag=request.app_version.tag,
                trust=app_version_pb2.APP_VERSION_TRUST_SANDBOXED,
            )
        )
    )
    app = GenerativeApp._from_proto(clients, app_pb2.App(rid=_APP, workspace_rid=_WORKSPACE, name="a", title="A"))
    return app, clients


@pytest.mark.parametrize(
    ("source", "expected"),
    [
        (None, {"index.html": b"<p>hi</p>"}),
        ("print('hi')", {"index.html": b"<p>hi</p>", "source.txt": b"print('hi')"}),
    ],
)
def test_publish_html_uploads_a_ustar_bundle_and_creates_a_sandboxed_version(uploads, source, expected) -> None:
    """Publishing uploads a strict ustar bundle to the app's workspace and creates a version from its key."""
    app, clients = _app()

    version = app.publish_html("<p>hi</p>", "release-1", source=source)

    ((workspace_rid, archive),) = uploads
    assert workspace_rid == _WORKSPACE
    assert archive[257:265] == b"ustar\x0000"
    with tarfile.open(fileobj=io.BytesIO(archive)) as tar:
        members = tar.getmembers()
        assert {m.name: tar.extractfile(m).read() for m in members} == expected  # type: ignore[union-attr]
    assert all(m.isfile() and m.mode == 0o644 and m.mtime == 0 for m in members)

    (call,) = clients.generative_app_versions.CreateAppVersion.call_args_list
    request: app_version_pb2.CreateAppVersionRequest = call.args[0]
    assert request.app_version == app_version_pb2.AppVersion(app_rid=_APP, tag="release-1")
    assert request.sandboxed_bundle.upload_object_key == _KEY
    assert not request.HasField("signed_bundle")
    assert version == GenerativeAppVersion(
        rid="ri.nova.main.app-version.3", app_rid=_APP, tag="release-1", created_at=0
    )


@pytest.mark.parametrize(("html", "source"), [("", None), ("<p>hi</p>", "")])
def test_publish_html_rejects_empty_files_before_uploading(uploads, html, source) -> None:
    """The service refuses empty bundle files, so nothing is uploaded for them."""
    app, clients = _app()

    with pytest.raises(ValueError):
        app.publish_html(html, "release-1", source=source)

    assert uploads == []
    clients.generative_app_versions.CreateAppVersion.assert_not_called()


@pytest.mark.parametrize("tag", ["", "Release-1", "-release", "has space", "a" * 129])
def test_publish_html_rejects_an_invalid_tag_before_uploading(uploads, tag) -> None:
    """A tag the service would refuse is rejected before the bundle is uploaded."""
    app, clients = _app()

    with pytest.raises(ValueError, match="tag"):
        app.publish_html("<p>hi</p>", tag)

    assert uploads == []
    clients.generative_app_versions.CreateAppVersion.assert_not_called()


def test_list_versions_follows_pages() -> None:
    """Listing reads every page of the app's versions and converts creation time."""
    app, clients = _app()
    created = Timestamp(seconds=1, nanos=5)
    clients.generative_app_versions.SearchAppVersions.side_effect = [
        app_version_pb2.SearchAppVersionsResponse(
            app_versions=[
                app_version_pb2.AppVersion(
                    rid="v2", app_rid=_APP, tag="b", trust=app_version_pb2.APP_VERSION_TRUST_SANDBOXED
                )
            ],
            next_page_token="next",
        ),
        app_version_pb2.SearchAppVersionsResponse(
            app_versions=[
                app_version_pb2.AppVersion(
                    rid="v1",
                    app_rid=_APP,
                    tag="a",
                    trust=app_version_pb2.APP_VERSION_TRUST_SANDBOXED,
                    created_at=created,
                )
            ]
        ),
    ]

    versions = app.list_versions()

    assert [(v.rid, v.created_at) for v in versions] == [("v2", 0), ("v1", 1_000_000_005)]
    requests = [call.args[0] for call in clients.generative_app_versions.SearchAppVersions.call_args_list]
    assert [(r.app_rid, r.HasField("page_token"), r.page_token) for r in requests] == [
        (_APP, False, ""),
        (_APP, True, "next"),
    ]


def test_list_versions_leaves_out_versions_that_are_not_sandboxed() -> None:
    """Signed, unset and newer trust levels are skipped, so an app holding signed versions can still be listed."""
    app, clients = _app()
    clients.generative_app_versions.SearchAppVersions.return_value = app_version_pb2.SearchAppVersionsResponse(
        app_versions=[
            app_version_pb2.AppVersion(rid="v3", tag="c", trust=app_version_pb2.APP_VERSION_TRUST_SANDBOXED),
            app_version_pb2.AppVersion(rid="v2", tag="b", trust=app_version_pb2.APP_VERSION_TRUST_SIGNED),
            app_version_pb2.AppVersion(rid="v1", tag="a"),
            app_version_pb2.AppVersion(rid="v0", tag="0", trust=99),  # type: ignore[arg-type]
        ]
    )

    assert [v.rid for v in app.list_versions()] == ["v3"]


@pytest.mark.parametrize(
    ("trust", "message"),
    [
        (app_version_pb2.APP_VERSION_TRUST_SIGNED, "signed bundle"),
        (app_version_pb2.APP_VERSION_TRUST_UNSPECIFIED, "trust level 0"),
        (99, "trust level 99"),
    ],
)
def test_publish_html_refuses_a_created_version_that_is_not_sandboxed(uploads, trust, message) -> None:
    """If the service answers a publish with anything but a sandboxed version, the error names that version."""
    app, clients = _app()
    clients.generative_app_versions.CreateAppVersion.side_effect = None
    clients.generative_app_versions.CreateAppVersion.return_value = app_version_pb2.CreateAppVersionResponse(
        app_version=app_version_pb2.AppVersion(rid="ri.nova.main.app-version.9", tag="release-1", trust=trust)
    )

    with pytest.raises(NominalError, match=message) as error:
        app.publish_html("<p>hi</p>", "release-1")

    assert "ri.nova.main.app-version.9" in str(error.value) and "'release-1'" in str(error.value)


@pytest.mark.parametrize("default_version_rid", [None, "ri.nova.main.app-version.3"])
def test_get_generative_app_reads_default_version_presence(default_version_rid) -> None:
    """An app with no default version has None rather than an empty RID."""
    clients = MagicMock()
    clients.generative_apps.GetApp.return_value = app_pb2.GetAppResponse(
        app=app_pb2.App(rid=_APP, workspace_rid=_WORKSPACE, default_version_rid=default_version_rid)
    )

    app = get_generative_app(NominalClient(_clients=clients), _APP)

    clients.generative_apps.GetApp.assert_called_once_with(app_pb2.GetAppRequest(app_rid=_APP))
    assert (app.workspace_rid, app.default_version_rid) == (_WORKSPACE, default_version_rid)
