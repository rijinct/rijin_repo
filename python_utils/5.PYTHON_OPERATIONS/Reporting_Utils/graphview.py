"""
Entity-Relationship (schema-level) Graph Node View
---------------------------------------------------------------------------
This is the SCHEMA view (entity types + relationships), as opposed to the
earlier INSTANCE view (individual node-per-record).

Key modeling point:
  - "Address" and "ContactInformation" are common, shared ENTITY TYPES.
  - Both the Customer entity and the Contact entity relate to the SAME
    Address entity type and the SAME ContactInformation entity type
    (i.e. there is one Address entity definition and one
    ContactInformation entity definition in the model — Customer records
    and Contact records each just create their own ROWS/instances against
    those same two shared entities, rather than each having its own
    separate Address/ContactInformation entity type).

Entities:
  Customer            - e.g. ABC Refinery
  Contact              - e.g. UBO 1, UBO 2 (role = UBO), linked back to Customer
  Address              - SHARED entity, referenced by both Customer and Contact
  ContactInformation   - SHARED entity, referenced by both Customer and Contact

Relationships (with cardinality):
  Customer  -> Address              (1 : N)   e.g. ABC Refinery has 2 addresses
  Customer  -> ContactInformation   (1 : N)
  Customer  -> Contact              (1 : N)   e.g. 2 UBO contacts
  Contact   -> Address              (1 : N)   uses the SAME Address entity
  Contact   -> ContactInformation   (1 : N)   uses the SAME ContactInformation entity

Run:
    python3 customer_contact_entity_schema.py
"""

import networkx as nx
import matplotlib.pyplot as plt
import matplotlib.patches as mpatches


def build_schema_graph() -> nx.MultiDiGraph:
    G = nx.MultiDiGraph()

    # ---- Entity type nodes (schema-level, not instances) ----
    G.add_node("Customer", type="Customer", label="Customer\n(e.g. ABC\nRefinery)")
    G.add_node("Contact", type="Contact", label="Contact\n(role attr.\ne.g. UBO)")
    G.add_node("Address", type="Shared", label="Address\n[SHARED]")
    G.add_node("ContactInformation", type="Shared", label="Contact\nInformation\n[SHARED]")

    # ---- Relationships with cardinality ----
    G.add_edge("Customer", "Address", rel="HAS_ADDRESS", card="1..N")
    G.add_edge("Customer", "ContactInformation", rel="HAS_CONTACT_INFO", card="1..N")
    G.add_edge("Customer", "Contact", rel="HAS_CONTACT", card="1..N")

    # Contact reuses the SAME shared Address / ContactInformation entities
    G.add_edge("Contact", "Address", rel="HAS_ADDRESS", card="1..N")
    G.add_edge("Contact", "ContactInformation", rel="HAS_CONTACT_INFO", card="1..N")

    return G


def layout() -> dict:
    return {
        "Customer": (0, 2.6),
        "Contact": (6, 2.6),
        "Address": (3, 0.4),
        "ContactInformation": (3, -2.2),
    }


def draw_schema_graph(G: nx.MultiDiGraph, output_path: str = "customer_contact_entity_schema.png") -> None:
    type_colors = {
        "Customer": "#2E86AB",
        "Contact": "#A23B72",
        "Shared": "#C0472B",  # distinct colour to call out the shared entities
    }

    pos = layout()
    node_colors = [type_colors[G.nodes[n]["type"]] for n in G.nodes]
    labels = {n: G.nodes[n]["label"] for n in G.nodes}
    sizes = [9500 for _ in G.nodes]

    plt.figure(figsize=(12, 11))

    nx.draw_networkx_nodes(
        G, pos, node_color=node_colors, node_size=sizes,
        edgecolors="black", linewidths=1.5,
    )
    nx.draw_networkx_labels(G, pos, labels=labels, font_size=11, font_weight="bold", font_color="white")

    # Draw each of the (possibly parallel) edges with its own curvature so
    # Customer->Address and Contact->Address are both visible converging
    # on the SAME Address node (visually proving it's shared).
    for i, (u, v, k, d) in enumerate(G.edges(keys=True, data=True)):
        rad = 0.15 if u == "Customer" else -0.15
        if v == "Contact" or u == "Contact" and v == "Address" and k == 0:
            pass
        nx.draw_networkx_edges(
            G, pos, edgelist=[(u, v)], arrows=True, arrowstyle="-|>", arrowsize=18,
            edge_color="#444444", width=1.8, node_size=sizes,
            connectionstyle=f"arc3,rad={rad}",
        )
        # midpoint label with relationship + cardinality
        x = (pos[u][0] + pos[v][0]) / 2
        y = (pos[u][1] + pos[v][1]) / 2
        offset = 0.55 if rad > 0 else -0.55
        plt.text(
            x + offset, y, f"{d['rel']}\n({d['card']})",
            fontsize=8, ha="center", va="center", color="#222222",
            bbox=dict(boxstyle="round,pad=0.25", fc="white", ec="#999999", lw=0.5),
        )

    legend_handles = [
        mpatches.Patch(color=type_colors["Customer"], label="Customer entity"),
        mpatches.Patch(color=type_colors["Contact"], label="Contact entity (role attribute)"),
        mpatches.Patch(color=type_colors["Shared"], label="Shared entity (Address / ContactInformation)"),
    ]
    plt.legend(handles=legend_handles, loc="upper left", fontsize=9, title="Entity Type")

    plt.title(
        "Entity-Relationship Schema View\nAddress & ContactInformation are shared entities used by both Customer and Contact",
        fontsize=12, fontweight="bold",
    )
    plt.axis("off")
    plt.xlim(-2.5, 8.5)
    plt.ylim(-3.8, 3.8)
    plt.tight_layout()
    plt.savefig(output_path, dpi=200, bbox_inches="tight")
    plt.close()
    print(f"Schema graph saved to: {output_path}")


def print_summary(G: nx.MultiDiGraph) -> None:
    print("=== Entity Types ===")
    for n, d in G.nodes(data=True):
        print(f"  [{d['type']}] {n}")

    print("\n=== Relationships ===")
    for u, v, d in G.edges(data=True):
        print(f"  {u:<10} --{d['rel']} ({d['card']})--> {v}")


if __name__ == "__main__":
    graph = build_schema_graph()
    print_summary(graph)
    draw_schema_graph(graph)