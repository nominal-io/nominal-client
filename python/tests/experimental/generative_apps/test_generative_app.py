from __future__ import annotations

import io
import tarfile
from unittest.mock import MagicMock

import grpc
import pytest
from google.api.httpbody_pb2 import HttpBody
from google.protobuf.timestamp_pb2 import Timestamp

from nominal.core.client import NominalClient
from nominal.exceptions import NominalNotFoundError
from nominal.experimental.generative_apps import (
    GenerativeApp,
    GenerativeAppVersion,
    GenerativeAppVersionTrust,
    get_generative_app,
)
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
    clients.app_version.CreateAppVersion.side_effect = lambda request: app_version_pb2.CreateAppVersionResponse(
        app_version=app_version_pb2.AppVersion(
            rid="ri.nova.main.app-version.3",
            tag=request.app_version.tag,
            trust=app_pb2.APP_VERSION_TRUST_SANDBOXED,
            libraries=request.sandboxed_bundle.libraries,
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
    assert all(m.isfile() for m in members)

    (call,) = clients.app_version.CreateAppVersion.call_args_list
    request: app_version_pb2.CreateAppVersionRequest = call.args[0]
    assert request.app_version == app_version_pb2.AppVersion(app_rid=_APP, tag="release-1")
    assert request.sandboxed_bundle.upload_object_key == _KEY
    assert not request.HasField("signed_bundle")
    assert version == GenerativeAppVersion(
        rid="ri.nova.main.app-version.3",
        tag="release-1",
        trust=GenerativeAppVersionTrust.SANDBOXED,
        created_at=0,
        libraries={},
    )


@pytest.mark.parametrize(("html", "source"), [("", None), ("<p>hi</p>", "")])
def test_publish_html_rejects_empty_files_before_uploading(uploads, html, source) -> None:
    """The service refuses empty bundle files, so nothing is uploaded for them."""
    app, clients = _app()

    with pytest.raises(ValueError):
        app.publish_html(html, "release-1", source=source)

    assert uploads == []
    clients.app_version.CreateAppVersion.assert_not_called()


@pytest.mark.parametrize("tag", ["0", "v1.2_rc-3", "a" * 128])
def test_publish_html_accepts_every_tag_the_service_allows(uploads, tag) -> None:
    """The local tag check passes the shortest, longest and most punctuated tags the service accepts."""
    app, _ = _app()

    assert app.publish_html("<p>hi</p>", tag).tag == tag


@pytest.mark.parametrize("tag", ["", "Release-1", "-release", "has space", "a" * 129])
def test_publish_html_rejects_an_invalid_tag_before_uploading(uploads, tag) -> None:
    """A tag the service would refuse is rejected before the bundle is uploaded."""
    app, clients = _app()

    with pytest.raises(ValueError, match="tag"):
        app.publish_html("<p>hi</p>", tag)

    assert uploads == []
    clients.app_version.CreateAppVersion.assert_not_called()


@pytest.mark.parametrize(
    "libraries",
    [
        None,
        {},
        {"datetime": 0, "three-d": 1000},
        {"a" * 64: 1},
        {f"library-{i}": 1 for i in range(32)},
    ],
)
def test_publish_html_requests_the_given_libraries(uploads, libraries) -> None:
    """Each library reaches the service with its major version and is reported back; omitted means none."""
    app, clients = _app()

    version = app.publish_html("<p>hi</p>", "release-1", libraries=libraries)

    (call,) = clients.app_version.CreateAppVersion.call_args_list
    requested = call.args[0].sandboxed_bundle.libraries
    assert [(library.name, library.major_version) for library in requested] == list((libraries or {}).items())
    assert version.libraries == (libraries or {})


@pytest.mark.parametrize(
    "libraries",
    [
        {"": 1},
        {"DateTime": 1},
        {"-datetime": 1},
        {"date_time": 1},
        {"a" * 65: 1},
        {"datetime": -1},
        {"datetime": 1001},
        {f"library-{i}": 1 for i in range(33)},
    ],
)
def test_publish_html_rejects_invalid_libraries_before_uploading(uploads, libraries) -> None:
    """Libraries the service would refuse are rejected before the bundle is uploaded."""
    app, clients = _app()

    with pytest.raises(ValueError, match="librar"):
        app.publish_html("<p>hi</p>", "release-1", libraries=libraries)

    assert uploads == []
    clients.app_version.CreateAppVersion.assert_not_called()


@pytest.mark.parametrize("major_version", [True, 1.0])
def test_publish_html_rejects_a_non_integer_library_version_before_uploading(uploads, major_version) -> None:
    """A major version that passes the range check but isn't an int is refused before the bundle is uploaded."""
    app, clients = _app()

    with pytest.raises(TypeError):
        app.publish_html("<p>hi</p>", "release-1", libraries={"datetime": major_version})

    assert uploads == []
    clients.app_version.CreateAppVersion.assert_not_called()


def test_versions_with_libraries_are_hashable(uploads) -> None:
    """A version can be kept in a set, although its libraries are a mapping."""
    app, _ = _app()

    version = app.publish_html("<p>hi</p>", "release-1", libraries={"datetime": 0})

    assert version in {version}


def test_list_versions_reads_every_page_and_converts_each_version() -> None:
    """Listing reads every page and reports each version's creation time and trust, unset trust included."""
    app, clients = _app()
    created = Timestamp(seconds=1, nanos=5)
    clients.app_version.SearchAppVersions.side_effect = [
        app_version_pb2.SearchAppVersionsResponse(
            app_versions=[app_version_pb2.AppVersion(rid="v2", tag="b", trust=app_pb2.APP_VERSION_TRUST_SANDBOXED)],
            next_page_token="next",
        ),
        app_version_pb2.SearchAppVersionsResponse(
            app_versions=[
                app_version_pb2.AppVersion(
                    rid="v1", tag="a", trust=app_pb2.APP_VERSION_TRUST_SIGNED, created_at=created
                ),
                app_version_pb2.AppVersion(rid="v0", tag="0"),
            ]
        ),
    ]

    versions = app.list_versions()

    assert [(v.rid, v.trust, v.created_at) for v in versions] == [
        ("v2", GenerativeAppVersionTrust.SANDBOXED, 0),
        ("v1", GenerativeAppVersionTrust.SIGNED, 1_000_000_005),
        ("v0", GenerativeAppVersionTrust.UNKNOWN, 0),
    ]
    requests = [call.args[0] for call in clients.app_version.SearchAppVersions.call_args_list]
    assert [(r.app_rid, r.HasField("page_token"), r.page_token) for r in requests] == [
        (_APP, False, ""),
        (_APP, True, "next"),
    ]


_VERSION = "ri.nova.main.app-version.3"


@pytest.mark.parametrize(
    "version",
    [
        _VERSION,
        GenerativeAppVersion(
            rid=_VERSION, tag="a", trust=GenerativeAppVersionTrust.SANDBOXED, created_at=0, libraries={}
        ),
    ],
)
def test_stream_file_yields_a_given_versions_bytes_in_order(version) -> None:
    """A version given by RID or object is requested once iterated, and each message's bytes come in order."""
    app, clients = _app()
    clients.app_version.GetAppVersionFile.return_value = iter(
        [HttpBody(content_type="text/plain", data=b"<p>"), HttpBody(data=b"hi</p>")]
    )

    chunks = app.stream_file("index.html", version=version)

    clients.app_version.GetAppVersionFile.assert_not_called()
    assert list(chunks) == [b"<p>", b"hi</p>"]
    clients.app_version.GetAppVersionFile.assert_called_once_with(
        app_version_pb2.GetAppVersionFileRequest(app_version_rid=_VERSION, path="index.html")
    )
    clients.nova.GetApp.assert_not_called()


def test_stream_file_reports_a_missing_file_when_iterated(fake_rpc_error) -> None:
    """A version or file the service can't find surfaces as NominalNotFoundError on the first iteration."""
    app, clients = _app()

    def refuse(request):
        raise fake_rpc_error(grpc.StatusCode.NOT_FOUND)
        yield  # makes this a stream that fails when first read, as the service's does

    clients.app_version.GetAppVersionFile.side_effect = refuse

    chunks = app.stream_file("missing.txt", version=_VERSION)

    with pytest.raises(NominalNotFoundError):
        next(chunks)


def test_stream_file_defaults_to_the_default_version_the_service_reports_now() -> None:
    """With no version, the default is looked up from the service, so one published after the fetch is read."""
    app, clients = _app()
    assert app.default_version_rid is None
    clients.nova.GetApp.return_value = app_pb2.GetAppResponse(
        app=app_pb2.App(rid=_APP, default_version_rid="ri.nova.main.app-version.9")
    )
    clients.app_version.GetAppVersionFile.return_value = iter([HttpBody(data=b"<p>new</p>")])

    assert list(app.stream_file("index.html")) == [b"<p>new</p>"]

    clients.app_version.GetAppVersionFile.assert_called_once_with(
        app_version_pb2.GetAppVersionFileRequest(app_version_rid="ri.nova.main.app-version.9", path="index.html")
    )


def test_stream_file_refuses_an_app_with_no_version_when_iterated() -> None:
    """With no version given, an app with nothing published raises on the first iteration and requests no file."""
    app, clients = _app()
    clients.nova.GetApp.return_value = app_pb2.GetAppResponse(app=app_pb2.App(rid=_APP))

    with pytest.raises(NominalNotFoundError, match="no published version"):
        next(app.stream_file("index.html"))

    clients.app_version.GetAppVersionFile.assert_not_called()


@pytest.mark.parametrize("default_version_rid", [None, "ri.nova.main.app-version.3"])
def test_get_generative_app_reads_default_version_presence(default_version_rid) -> None:
    """An app with no default version has None rather than an empty RID."""
    clients = MagicMock()
    clients.nova.GetApp.return_value = app_pb2.GetAppResponse(
        app=app_pb2.App(rid=_APP, workspace_rid=_WORKSPACE, default_version_rid=default_version_rid)
    )

    app = get_generative_app(NominalClient(_clients=clients), _APP)

    clients.nova.GetApp.assert_called_once_with(app_pb2.GetAppRequest(app_rid=_APP))
    assert (app.workspace_rid, app.default_version_rid) == (_WORKSPACE, default_version_rid)
