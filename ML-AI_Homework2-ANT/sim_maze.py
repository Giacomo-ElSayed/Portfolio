"""Maze in MuJoCo + online execution (AI plans, the learned policy walks).

The maze is centred in the world, shifted by L/2 so that block edges fall on multiples of L.
"""
import numpy as np
import mujoco
from ant_skeleton import walk_to, reset_ant       # TODO: adjust if you renamed them

MOVES = [(-1, 0), (0, 1), (1, 0), (0, -1)]


# ---------------------------------------------------------------- grid <-> world
def cell_center(cell, shape, L):
    """Block edges fall on multiples of L (odd shapes): with L = 1 they coincide with the floor grid lines."""
    return np.array([(cell[0] - (shape[0] - 1) / 2 + 0.5) * L, (cell[1] - (shape[1] - 1) / 2 + 0.5) * L])


def cell_of(xy, shape, L):
    return (int(round(xy[0] / L + (shape[0] - 1) / 2 - 0.5)), int(round(xy[1] / L + (shape[1] - 1) / 2 - 0.5)))


def build_scene(mjcf_xml, maze, goal, L, tol, wall_h=0.4):
    """Ant model + one box per wall block + a green disc (radius tol) on the goal."""
    geoms = []
    for r, c in np.argwhere(maze == 1):
        x, y = cell_center((r, c), maze.shape, L)
        geoms.append(f'<geom type="box" pos="{x} {y} {wall_h/2}" size="{L/2} {L/2} {wall_h/2}" rgba="0.7 0.35 0 1"/>')
    gx, gy = cell_center(goal, maze.shape, L)
    geoms.append(f'<geom type="cylinder" pos="{gx} {gy} 0.001" size="{tol} 0.001" '
                 f'contype="0" conaffinity="0" rgba="0.3 0.8 0.3 1"/>')
    return mujoco.MjModel.from_xml_string(mjcf_xml.replace("</worldbody>", "\n".join(geoms) + "\n</worldbody>"))


# ---------------------------------------------------------------- perception
def new_known(maze):
    """Unknown maze: only the outer frame is known, inside everything looks free."""
    known = np.zeros_like(maze)
    known[0, :] = known[-1, :] = known[:, 0] = known[:, -1] = 1
    return known


def sense(maze, known, cell):
    """The Ant perceives the walls around its cell (4 neighbours)."""
    for dr, dc in MOVES:
        r, c = cell[0] + dr, cell[1] + dc
        if 0 <= r < maze.shape[0] and 0 <= c < maze.shape[1]:
            known[r, c] = maze[r, c]


# ---------------------------------------------------------------- online execution
def execute(mj_model, policy, encode_state, maze, start, goal, plan_fn, cfg,
            known_maze=True, seed=0, on_step=None):
    """One action = one cell. plan_fn(known, cell, goal) -> list of cells or None.

    Loop: sense -> (re)plan if needed -> walk to the centre of the next cell
    -> locate the Ant on the grid -> repeat. Returns a dict with the metrics.
    """
    L = cfg.get("cell", 1.0)                                       # TODO
    rng = np.random.default_rng(seed)
    known = maze.copy() if known_maze else new_known(maze)
    data = reset_ant(mj_model, rng)
    data.qpos[:2] = cell_center(start, maze.shape, L)              # spawn in the start cell
    mujoco.mj_forward(mj_model, data)

    step_cb = (lambda: on_step(data)) if on_step else None        # on_step(data) after every control step
    cell, plan = start, plan_fn(known, start, goal)
    first_len = len(plan) - 1 if plan else None
    max_actions = cfg.get("max_actions_factor", 3) * (first_len or 1) + 10     # TODO
    actions = replans = 0
    visited = [cell]
    while cell != goal and plan is not None and actions < max_actions:
        sense(maze, known, cell)
        i = plan.index(cell) if cell in plan else None
        if i is None or known[plan[i + 1]]:                        # off the plan or next cell is a wall
            plan, replans = plan_fn(known, cell, goal), replans + 1
            if plan is None:
                break
            i = 0
        walk_to(mj_model, data, policy, cell_center(plan[i + 1], maze.shape, L),
                encode_state, rng, cfg, on_step=step_cb)
        cell = cell_of(data.qpos[:2], maze.shape, L)               # the cell comes from the simulation
        actions += 1
        visited.append(cell)
    return dict(success=cell == goal, actions=actions, first_plan=first_len,
                replans=replans, visited=visited)
