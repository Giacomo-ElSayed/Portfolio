# Same folder: ant_env.py, ant_skeleton.py, sim_maze.py, maze_lib.py and the checkpoint ant_policy.pt
import pandas as pd
import torch
from ant_env import mjcf_xml, encode_state
from ant_skeleton import AntMLP
from maze_lib import gen_maze, grid_search, AStar, manhattan
from sim_maze import build_scene, execute

ck = torch.load("ant_policy.pt", weights_only=False)          # TODO: path; weights_only=False: it holds numpy arrays
model = AntMLP(ck["mean"], ck["std"], ck["cfg"]["hidden"])
model.load_state_dict(ck["state"]); model.eval()
cfg = {**ck["cfg"], "cell": 1.0, "tol": 0.1}                  # TODO

plan_fn = lambda known, a, b: grid_search(AStar, manhattan, a, b, known)["path"]

rows = []
for size in (9, 11, 15):                                     # TODO: odd sizes
    for s in range(20):                                      # TODO: seeds
        maze, start, goal = gen_maze(size, s)
        scene = build_scene(mjcf_xml, maze, goal, cfg["cell"], cfg["tol"])
        shortest = grid_search(AStar, manhattan, start, goal, maze)["cost"]
        for known in (True, False):
            r = execute(scene, model, encode_state, maze, start, goal, plan_fn, cfg,
                        known_maze=known, seed=s)
            rows.append(dict(size=size, seed=s, known=known, shortest=shortest,
                             **{k: v for k, v in r.items() if k != "visited"}))
df = pd.DataFrame(rows)
df.groupby(["size", "known"]).agg(success=("success", "mean"), actions=("actions", "mean"),
                                  first_plan=("first_plan", "mean"), replans=("replans", "mean"),
                                  shortest=("shortest", "mean"))
