# Same session as maze_run.py: model, cfg, mjcf_xml, encode_state, plan_fn already defined.
# Colab: pip install mediapy, and os.environ["MUJOCO_GL"] = "egl" BEFORE the first `import mujoco`.
# One run of the unknown maze, two videos written to disk frame by frame (nothing piles up in memory):
#   maze_top.mp4  top view of the whole maze, sped up (one frame every SKIP control steps)
#   maze_pov.mp4  camera behind the Ant, real time (every control step, 25 fps)
import numpy as np, mujoco, mediapy as media
from IPython.display import Video, display
from maze_lib import gen_maze
from sim_maze import build_scene, cell_center, cell_of, execute

SIZE, SEED, SKIP = 15, 13, 8          # TODO: SKIP = speed-up of the top view
TRAIL = (0.2, 0.6, 1.0, 0.5)          # TODO: RGBA of the visited cells
POV_DIST, POV_ELEV, SMOOTH = 1.8, -35, 0.95    # TODO: follow camera (distance [m], elevation [deg], heading inertia)
TOP_SHAPE, POV_SHAPE = (480, 640), (360, 480)  # TODO: (height, width)

L = cfg["cell"]
maze, start, goal = gen_maze(SIZE, SEED)
scene = build_scene(mjcf_xml, maze, goal, L, cfg["tol"])
trail = set()                                                 # cells the Ant has been in

top_r, pov_r = mujoco.Renderer(scene, *TOP_SHAPE), mujoco.Renderer(scene, *POV_SHAPE)
top = mujoco.MjvCamera()                                      # top view of the whole maze
top.lookat[:] = *cell_center(((SIZE - 1) / 2,) * 2, maze.shape, L), 0
top.distance = 1.25 * SIZE * L; top.elevation = -90; top.azimuth = 90
pov = mujoco.MjvCamera(); pov.distance, pov.elevation = POV_DIST, POV_ELEV
heading = cell_center(goal, maze.shape, L) - cell_center(start, maze.shape, L)
heading = heading / np.linalg.norm(heading)                  # initial camera direction: towards the goal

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

def follow(data):
    """Camera behind the direction of travel (the torso yaw spins, so it is not used): smoothed velocity heading."""
    global heading
    v = data.qvel[:2]
    if np.linalg.norm(v) > 0.05:
        heading = SMOOTH * heading + (1 - SMOOTH) * v / np.linalg.norm(v)
        if np.linalg.norm(heading) > 1e-6:
            heading = heading / np.linalg.norm(heading)
    pov.lookat[:] = data.qpos[0], data.qpos[1], 0.05
    pov.azimuth = np.degrees(np.arctan2(heading[1], heading[0]))

def render(r, cam, data):
    r.update_scene(data, camera=cam)
    draw_trail(r.scene)
    return r.render()

n, last = 0, {}
with media.VideoWriter("maze_top.mp4", TOP_SHAPE, fps=25) as w_top, \
     media.VideoWriter("maze_pov.mp4", POV_SHAPE, fps=25) as w_pov:
    def grab(data):
        global n
        n += 1
        trail.add(cell_of(data.qpos[:2], maze.shape, L))      # every control step
        follow(data)
        last["pov"] = render(pov_r, pov, data); w_pov.add_image(last["pov"])
        if n % SKIP == 0:
            last["top"] = render(top_r, top, data); w_top.add_image(last["top"])

    r = execute(scene, model, encode_state, maze, start, goal, plan_fn, cfg,
                known_maze=False, seed=SEED, on_step=grab)
    for _ in range(25):                                       # hold the last frames for 1 s
        w_top.add_image(last["top"]); w_pov.add_image(last["pov"])
top_r.close(); pov_r.close()
print({k: v for k, v in r.items() if k != "visited"}, "| control steps:", n, "| cells visited:", len(trail))

display(Video("maze_top.mp4", embed=True, width=640))
display(Video("maze_pov.mp4", embed=True, width=480))
