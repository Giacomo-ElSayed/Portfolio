"""Ant walk policy (behaviour cloning). Minimal version: fill the TODOs."""
import itertools
import numpy as np
import torch
from torch import nn
from torch.utils.data import Dataset, DataLoader
import mujoco

# TODO: set your own values
CFG = dict(
    fractions=(0.8, 0.1, 0.1),   # train / val / test, by episode
    only_success=False,          # True: train only on successful episodes
    hidden=(256, 256),
    lr=1e-3,
    batch_size=256,
    epochs=60,
    seed=0,
    # walking
    tol=0.1,                     # reached if distance to target < tol [m]
    max_steps=500,
    stall_speed=0.05,            # torso speed below this = stalled [m/s]
    stall_steps=5,
    kick=0.5,                    # amplitude of random torques to unstick
)
GRID = dict(hidden=[(128, 128), (256, 256)], lr=[1e-3, 3e-4])   # TODO


# ---------------------------------------------------------------- data
def split_episodes(episode, perturbed, fractions, seed):
    """Episode ids (train, val, test). `perturbed` is per-episode (indexed by id)."""
    rng = np.random.default_rng(seed)
    ids = np.unique(episode)
    parts = [[], [], []]
    for flag in (0, 1):                          # keep the perturbed share in each split
        g = rng.permutation(ids[perturbed[ids] == flag])
        a = int(fractions[0] * len(g))
        b = a + int(fractions[1] * len(g))
        for p, chunk in zip(parts, (g[:a], g[a:b], g[b:])):
            p.extend(chunk)
    return [np.array(p) for p in parts]


def select_rows(episode, ids, success=None, only_success=False):
    mask = np.isin(episode, ids)
    if only_success:                             # `success` is per-episode
        mask &= success[episode].astype(bool)
    return mask


class AntDataset(Dataset):
    def __init__(self, obs, act, mean, std):
        self.x = torch.tensor((obs - mean) / std, dtype=torch.float32)
        self.y = torch.tensor(act, dtype=torch.float32)

    def __len__(self):
        return len(self.x)

    def __getitem__(self, i):
        return self.x[i], self.y[i]


def build_datasets(dataset, cfg):
    """train_ds, val_ds, test_ds, mean, std (stats from train only)."""
    ep = dataset["episode"]
    tr, va, te = split_episodes(ep, dataset["episode_perturbed"], cfg["fractions"], cfg["seed"])
    obs, act = dataset["observations"], dataset["actions"]
    m_tr = select_rows(ep, tr, dataset["episode_success"], cfg["only_success"])
    mean, std = obs[m_tr].mean(0), obs[m_tr].std(0) + 1e-6
    # val and test always use all their episodes, so results stay comparable
    sets = [AntDataset(obs[m], act[m], mean, std)
            for m in (m_tr, select_rows(ep, va), select_rows(ep, te))]
    return (*sets, mean, std)


def build_loaders(train_ds, val_ds, test_ds, batch_size):
    return (DataLoader(train_ds, batch_size, shuffle=True),
            DataLoader(val_ds, batch_size),
            DataLoader(test_ds, batch_size))


# ---------------------------------------------------------------- model
class AntMLP(nn.Module):
    def __init__(self, mean, std, hidden=(256, 256)):
        super().__init__()
        self.register_buffer("mean", torch.tensor(mean, dtype=torch.float32))
        self.register_buffer("std", torch.tensor(std, dtype=torch.float32))
        sizes, layers = [28, *hidden], []
        for i, o in zip(sizes[:-1], sizes[1:]):
            layers += [nn.Linear(i, o), nn.Tanh()]          # TODO: activation
        self.net = nn.Sequential(*layers, nn.Linear(sizes[-1], 8), nn.Tanh())

    def forward(self, x):                        # x: already normalised by the dataset
        return self.net(x)

    def act(self, state):                        # raw state from encode_state
        with torch.no_grad():
            x = (torch.as_tensor(state, dtype=torch.float32) - self.mean) / self.std
            return self.net(x).numpy()


# ---------------------------------------------------------------- training
def run_epoch(model, loader, optimizer=None):
    train = optimizer is not None
    model.train(train)
    total, n = 0.0, 0
    with torch.set_grad_enabled(train):
        for x, y in loader:
            loss = nn.functional.mse_loss(model(x), y)    # TODO: other loss?
            if train:
                optimizer.zero_grad()
                loss.backward()
                optimizer.step()
            total += loss.item() * len(x)
            n += len(x)
    return total / n


def fit(model, train_loader, val_loader, cfg):
    opt = torch.optim.Adam(model.parameters(), lr=cfg["lr"])   # TODO: scheduler?
    hist, best, best_state = [], float("inf"), None
    for e in range(cfg["epochs"]):
        tr, va = run_epoch(model, train_loader, opt), run_epoch(model, val_loader)
        hist.append((tr, va))
        if va < best:
            best, best_state = va, {k: v.clone() for k, v in model.state_dict().items()}
    model.load_state_dict(best_state)
    return model, hist


def grid_search(dataset, base_cfg, grid):
    """Returns the results sorted by validation loss. Add training time if you want."""
    results = []
    for values in itertools.product(*grid.values()):
        cfg = {**base_cfg, **dict(zip(grid.keys(), values))}
        tr_ds, va_ds, te_ds, mean, std = build_datasets(dataset, cfg)
        tr_l, va_l, _ = build_loaders(tr_ds, va_ds, te_ds, cfg["batch_size"])
        model, hist = fit(AntMLP(mean, std, cfg["hidden"]), tr_l, va_l, cfg)
        results.append((min(h[1] for h in hist), dict(zip(grid.keys(), values))))
    return sorted(results, key=lambda r: r[0])


# ---------------------------------------------------------------- testing
def offline_test(model, test_loader):
    return run_epoch(model, test_loader)         # sanity check only


def walk_to(mj_model, data, policy, target, encode_state, rng, cfg, on_step=None):
    """Walk to `target` (world xy). Returns (reached, kicks).
    on_step: optional callback after every control step (e.g. to record frames)."""
    stall = kicks = 0
    for k in range(cfg["max_steps"]):
        state, _ = encode_state(mj_model, data, target)
        if state[0] < cfg["tol"]:
            return True, kicks
        slow = np.linalg.norm(state[6:9]) < cfg["stall_speed"] and k > 5
        stall = stall + 1 if slow else 0
        if stall >= cfg["stall_steps"]:          # frozen standing: random torques
            stall, kicks = 0, kicks + 1
            for _ in range(8):
                data.ctrl[:] = rng.uniform(-cfg["kick"], cfg["kick"], 8)
                mujoco.mj_step(mj_model, data, 4)
                if on_step:
                    on_step()
            continue
        data.ctrl[:] = policy.act(state)
        mujoco.mj_step(mj_model, data, 4)        # 4 x 0.01 s = dataset control step
        if on_step:
            on_step()
    return False, kicks


DIRS = np.array([[1, 0], [0, 1], [-1, 0], [0, -1]])      # north = +x


def reset_ant(mj_model, rng):
    """Fresh Ant at the origin: random yaw, joints like the dataset starts."""
    data = mujoco.MjData(mj_model)
    mujoco.mj_resetData(mj_model, data)
    yaw = rng.uniform(-np.pi, np.pi)
    data.qpos[3:7] = [np.cos(yaw / 2), 0, 0, np.sin(yaw / 2)]
    data.qpos[7:] = rng.uniform(np.tile([-0.1, 0.0], 4), np.tile([0.1, 0.1], 4))
    mujoco.mj_forward(mj_model, data)
    return data


def eval_single_cell(mj_model, policy, encode_state, cfg):
    """Fresh start, random yaw, 4 directions, n_seeds seeds -> success rates."""
    cell, n_seeds = cfg.get("cell", 0.8), cfg.get("n_seeds", 10)   # TODO
    ok = ok_pure = n = 0
    for seed in range(n_seeds):
        rng = np.random.default_rng(seed)
        for d in DIRS:
            data = reset_ant(mj_model, rng)
            reached, kicks = walk_to(mj_model, data, policy, cell * d, encode_state, rng, cfg)
            ok += reached
            ok_pure += reached and kicks == 0       # policy alone, no stall recovery
            n += 1
    return {"success": ok / n, "success_no_kicks": ok_pure / n, "trials": n}


def eval_chain(mj_model, policy, encode_state, cfg):
    """Chains of consecutive cells, NO reset in between. Stops at the first failure."""
    cell = cfg.get("cell", 1)                                   # TODO i set 1 to test it for online execution
    n_chains, length = cfg.get("n_chains", 10), cfg.get("chain_len", 30)
    done, complete, kicks_tot, attempts = [], 0, 0, 0
    for seed in range(n_chains):
        rng = np.random.default_rng(seed)
        data, pos, n_ok = reset_ant(mj_model, rng), np.zeros(2), 0
        for _ in range(length):
            pos = pos + cell * DIRS[rng.integers(4)]
            reached, kicks = walk_to(mj_model, data, policy, pos, encode_state, rng, cfg)
            kicks_tot += kicks
            attempts += 1
            if not reached:
                break
            n_ok += 1
        done.append(n_ok)
        complete += n_ok == length
    return {"complete_chains": complete / n_chains, "mean_cells": float(np.mean(done)),
            "per_cell_success": sum(done) / attempts, "kicks_per_cell": kicks_tot / attempts}
