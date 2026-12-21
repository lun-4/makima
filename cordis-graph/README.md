# cordis-graph

The lifecycle state machine for Cordis plugin hosts: instances, contracts, bindings, and the order in which they load and unload. Pure `std`, with no Lua and no makima types.

## Origin

Copied from [lunette](https://github.com/philpax/lunette), `crates/lunette/src/plugin/graph/`, at commit `1d5b1e3a8e27c0c442feb9da11112e217723038d`.

lunette as a whole is GPL. philpax approved using this code under MIT in [philpax/lunette#102](https://github.com/philpax/lunette/issues/102).

The model follows Shi, Zhang and Cui, "A Programming Paradigm for Spatiotemporal Composability" ([arXiv:2608.25512](https://arxiv.org/abs/2608.25512)).

This crate depends on nothing in makima, so it can move to its own repository with `git subtree split`.
