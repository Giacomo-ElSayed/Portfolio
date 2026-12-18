"""Maze generation and search: the reusable cells of AI_Maze.ipynb with algorithms refactored compared to standard implementations, for cleaner reading"""
import heapq, random, time
import numpy as np
import pandas as pd
import matplotlib.pyplot as plt

seed = 327

SIZES = [11, 21, 51, 101, 201]     # side lengths
SEEDS = range(10)                  # mazes per size with their own seeds
LOOPS = 0.1                        # fraction of removable walls that are opened, done opening loops

#Maze generation function, parametrized on equal-side lenght size
MOVES = [(-1, 0), (0, 1), (1, 0), (0, -1)]      # unit cost each

def gen_maze(size=11, seed=seed, loops=LOOPS):
    """Grid of blocks (1 = wall, 0 = free), `size` odd. Returns maze, start, goal.

    Rooms sit on odd indices. A depth-first walk carves a perfect maze (a unique path
    between any two cells); then a fraction `loops` of the walls between two free rooms
    is opened, so that alternative paths exist. Same seed gets same maze.
    The goal is reachable by construction. Default maze size contructor is 11 but in the AI_Maze notebook all SIZES are tested.
    """
    assert size % 2 == 1 and size >= 5, "size must be odd"
    rng = random.Random(seed)
    maze = np.ones((size, size), dtype=np.int8)
    maze[1, 1] = 0
    stack = [(1, 1)]
    while stack:
        r, c = stack[-1]
        nxt = [(r + 2*dr, c + 2*dc, dr, dc) for dr, dc in MOVES
               if 0 < r + 2*dr < size - 1 and 0 < c + 2*dc < size - 1 and maze[r + 2*dr, c + 2*dc]]
        if not nxt:
            stack.pop()
            continue
        nr, nc, dr, dc = rng.choice(nxt)
        maze[r + dr, c + dc] = maze[nr, nc] = 0
        stack.append((nr, nc))
    walls = [(r, c) for r in range(1, size - 1) for c in range(1, size - 1)
             if maze[r, c] and (r + c) % 2 == 1                      # wall between two rooms
             and sum(maze[r + dr, c + dc] == 0 for dr, dc in MOVES) == 2]
    for r, c in rng.sample(walls, int(loops * len(walls))):          
        maze[r, c] = 0
    return maze, (1, 1), (size - 2, size - 2)                        


def print_maze(maze, start=None, goal=None, path=None):
    out = [["#" if v else " " for v in row] for row in maze]
    for r, c in (path or []): out[r][c] = "."
    if start: out[start[0]][start[1]] = "S"
    if goal: out[goal[0]][goal[1]] = "G"
    print("\n".join("".join(row) for row in out))

#  heuristics
def manhattan(a, b):
    """Admissible and consistent on a 4-connected grid with unit costs:
    every move changes |dr| + |dc| by exactly 1, so h(n) <= 1 + h(n') and h(goal) = 0
    """
    return abs(a[0] - b[0]) + abs(a[1] - b[1])

def zero(a, b):
    return 0

#A*
def neighbors(maze, cell):
    r, c = cell
    return [(r + dr, c + dc) for dr, dc in MOVES
            if 0 <= r + dr < maze.shape[0] and 0 <= c + dc < maze.shape[1] and not maze[r + dr, c + dc]]


class Solver:
    """Best-first search on the grid"""
    def __init__(self, heuristic):
        self.h = heuristic

    def priority(self, g, h):
        raise NotImplementedError

    def solve(self, maze, start, goal):
        """Returns dict: path (list of cells or None), cost, expanded, time."""
        t0 = time.perf_counter()
        tie = 0                                                       # tie-breaking: FIFO
        heap = [(self.priority(0, self.h(start, goal)), tie, 0, start)]
        best, parent, closed, expanded = {start: 0}, {start: None}, set(), 0
        while heap:
            _, _, g, cell = heapq.heappop(heap)
            if cell in closed:
                continue
            closed.add(cell)
            expanded += 1
            if cell == goal:
                path = []
                while cell is not None:
                    path.append(cell)
                    cell = parent[cell]
                return dict(path=path[::-1], cost=g, expanded=expanded, time=time.perf_counter() - t0)
            for nb in neighbors(maze, cell):
                if nb not in closed and (nb not in best or g + 1 < best[nb]):
                    best[nb], parent[nb] = g + 1, cell
                    tie += 1
                    heapq.heappush(heap, (self.priority(g + 1, self.h(nb, goal)), tie, g + 1, nb))
        return dict(path=None, cost=None, expanded=expanded, time=time.perf_counter() - t0)


class AStar(Solver):
    def priority(self, g, h): return g + h

class UCS(Solver):                   
    def priority(self, g, h): return g

class Greedy(Solver):              
    def priority(self, g, h): return h


def grid_search(solver, heuristic, start, goal, maze):
    return solver(heuristic).solve(maze, start, goal)


def evaluate(solvers, sizes=SIZES, seeds=SEEDS, loops=LOOPS):
    """One row per (size, seed, solver): path cost, expanded nodes, run time"""
    rows = []
    for size in sizes:
        for s in seeds:
            maze, start, goal = gen_maze(size, s, loops)
            for name, (solver, h) in solvers.items():
                r = grid_search(solver, h, start, goal, maze)
                rows.append(dict(size=size, seed=s, solver=name,
                                 cost=r["cost"], expanded=r["expanded"], time=r["time"]))
    return pd.DataFrame(rows)

SOLVERS = {"A*": (AStar, manhattan), "UCS": (UCS, zero), "Greedy": (Greedy, manhattan)}
