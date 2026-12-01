"""Build the standalone workshop page with track data embedded."""

import json
from pathlib import Path


ROOT = Path(__file__).parent
source = (ROOT / "frontend" / "index.html").read_text(encoding="utf-8")
tracks = json.loads((ROOT / "data" / "tracks.json").read_text(encoding="utf-8"))
embedded = json.dumps(tracks, ensure_ascii=False, separators=(",", ":")).replace("</", "<\\/")

source = source.replace(
    "let state = { view:'landing', tracks:[], trackData:null, step:0, done:{} };",
    f"const TRACKS_DATA = {embedded};\n"
    "const TRACKS_BY_ID = Object.fromEntries(TRACKS_DATA.tracks.map(track => [track.id, track]));\n\n"
    "let state = { view:'landing', tracks:[], trackData:null, step:0, done:{} };",
)

source = source.replace(
    """async function init() {
  const res = await fetch('/api/tracks');
  state.tracks = await res.json();
  render();
}

async function selectTrack(id) {
  const res = await fetch('/api/tracks/'+id);
  state.trackData = await res.json();
  state.step = 0;
  state.done = loadProgress(id);
  state.view = 'track';
  render();
  window.scrollTo(0,0);
}""",
    """function init() {
  state.tracks = TRACKS_DATA.tracks.map(track => ({
    id: track.id,
    title: track.title,
    subtitle: track.subtitle,
    description: track.description,
    icon: track.icon,
    color: track.color,
    estimatedMinutes: track.estimatedMinutes,
    stepCount: track.steps.length,
    participantCount: track.participantCount || 0
  }));
  render();
}

function selectTrack(id) {
  state.trackData = TRACKS_BY_ID[id];
  state.step = 0;
  state.done = loadProgress(id);
  state.view = 'track';
  render();
  window.scrollTo(0,0);
}""",
)

(ROOT / "frontend" / "index_static.html").write_text(source, encoding="utf-8")
print("frontend/index_static.html generated")
