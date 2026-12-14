export interface ChildLink {
  agentPath: readonly string[];
  callId: string;
  childSessionId: string;
  status?: string;
  parentSessionId?: string;
}

export interface SessionNode extends ChildLink {
  children: SessionNode[];
}

export interface SessionTree {
  nativeSessionId: string;
  children: SessionNode[];
  /** Missing, ambiguous or cyclic parent links. Do not silently assign these to the root. */
  unlinked: SessionNode[];
}

/** Resolve late links after the fold. Native parent identity takes precedence
 * over paths. Native child links carry the child's path, whereas attributed
 * tool-only links carry the path of the caller. */
export function sessionTreeOf(nativeSessionId: string, links: Iterable<ChildLink>): SessionTree {
  const tree: SessionTree = { nativeSessionId, children: [], unlinked: [] };
  const nodes: SessionNode[] = [];
  const sessions = new Map<string, SessionNode>();
  const paths = new Map<string, SessionNode | undefined>();
  for (const link of links) {
    const node: SessionNode = { ...link, children: [] };
    nodes.push(node);
    if (link.childSessionId) sessions.set(link.childSessionId, node);
    const path = link.childSessionId ? link.agentPath : [...link.agentPath, link.callId];
    const key = JSON.stringify(path);
    paths.set(key, paths.has(key) ? undefined : node);
  }

  const parents = new Map<SessionNode, SessionNode>();
  for (const node of nodes) {
    const { parentSessionId, childSessionId, agentPath } = node;
    if (childSessionId && childSessionId === nativeSessionId) {
      tree.unlinked.push(node);
      continue;
    }
    const parentPath = childSessionId ? agentPath.slice(0, -1) : agentPath;
    if (parentSessionId ? parentSessionId === nativeSessionId : !parentPath.length) {
      tree.children.push(node);
      continue;
    }
    const parent = parentSessionId ? sessions.get(parentSessionId) : paths.get(JSON.stringify(parentPath));
    if (parent) parents.set(node, parent);
    else tree.unlinked.push(node);
  }

  // No recursion: a deep or malformed recording must remain inspectable.
  const checked = new Set<SessionNode>();
  for (const node of parents.keys()) {
    if (checked.has(node)) continue;
    const chain = new Set<SessionNode>();
    let next: SessionNode | undefined = node;
    while (next && !checked.has(next)) {
      if (chain.has(next)) {
        // Remove all edges in the cycle, preserving any ordinary descendants.
        const first = next;
        do {
          const previous: SessionNode = next;
          next = parents.get(previous)!;
          parents.delete(previous);
          tree.unlinked.push(previous);
        } while (next !== first);
        break;
      }
      chain.add(next);
      next = parents.get(next);
    }
    for (const item of chain) checked.add(item);
  }
  for (const [node, parent] of parents) parent.children.push(node);
  return tree;
}
