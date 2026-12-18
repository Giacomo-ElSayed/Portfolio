# Same session as maze_run.py: model, cfg, mjcf_xml, encode_state, plan_fn already defined.
# Colab: pip install mediapy, and os.environ["MUJOCO_GL"] = "egl" BEFORE the first `import mujoco`.
import numpy as np, mujoco, mediapy as media
from maze_lib import gen_maze
from sim_maze import build_scene, cell_center, cell_of, execute

SIZE, SEED, SKIP = 15, 13, 8          # TODO: SKIP = speed-up (one frame every SKIP control steps = 0.04 s each)
TRAIL = (0.2, 0.6, 1.0, 0.5)          # TODO: RGBA of the visited cells
L = cfg["cell"]
maze, start, goal = gen_maze(SIZE, SEED)
scene = build_scene(mjcf_xml, maze, goal, L, cfg["tol"])

renderer = mujoco.Renderer(scene, 480, 640)
cam = mujoco.MjvCamera()                                     # top view of the whole maze
cam.lookat[:] = 0, 0, 0
cam.distance = 1.25 * SIZE * L; cam.elevation = -90; cam.azimuth = 90

trail, frames, n = set(), [], 0                               # trail = cells the Ant has been in

def draw_trail(sc):
    """Flat translucent tiles on the visited cells (drawn into the frame only, not into the physics)."""
    for cell in trail:
        if sc.ngeom >= sc.maxgeom:
            break
        x, y = cell_center(cell, maze.shape, L)
        mujoco.mjv_initGeom(sc.geoms[sc.ngeom], mujoco.mjtGeom.mjGEOM_BOX,
                            np.array([0.45 * L, 0.45 * L, 0.002]), np.array([x, y, 0.003]),
                            np.eye(3).flatten(), np.array(TRAIL, dtype=np.float32))
        sc.ngeom += 1

def grab(data):
    global n
    n += 1
    trail.add(cell_of(data.qpos[:2], maze.shape, L))          # every control step
    if n % SKIP == 0:                                         # but a frame only every SKIP steps
        renderer.update_scene(data, camera=cam)
        draw_trail(renderer.scene)
        frames.append(renderer.render())

r = execute(scene, model, encode_state, maze, start, goal, plan_fn, cfg,
            known_maze=False, seed=SEED, on_step=grab)
renderer.close()
frames += [frames[-1]] * 25                                  # hold the last frame for 1 s
print({k: v for k, v in r.items() if k != "visited"}, "| frames:", len(frames), "| cells visited:", len(trail))

media.write_video("maze_unknown.mp4", frames, fps=25)
media.show_video(frames, fps=25)
