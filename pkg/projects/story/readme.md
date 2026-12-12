# story

A code viewer for the ReifyDB codebase: fn cards on a canvas, real source, calls and callers to follow.

Step 1 of the proof of concept: the web interface on shards made from a SCIP index of the workspace.

```
make install
make dev STORY_DATA=/path/to/out
```

Open `http://localhost:5173/#fn/<fn id>`, for example `#fn/store_operator::store::walk::Walk::next`.
