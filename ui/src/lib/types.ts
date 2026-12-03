// The read API's answers (see /api/v1/openapi.json).

export type State = "START" | "RUNNING" | "COMPLETE" | "FAIL" | "ABORT" | "OTHER";
export type Facets = Record<string, unknown>;

export interface NodeRef { namespace: string; name: string }
export interface Namespace { name: string; jobs: number; datasets: number }
export interface Paged<T> { items: T[]; total: number; offset: number; limit: number }

export interface RunSummary { id: string; state: State; started: string | null; ended: string | null; updated: string }
export interface JobSummary extends NodeRef { inputs: NodeRef[]; outputs: NodeRef[]; latestRun: RunSummary | null; updated: string | null }
export interface Job extends JobSummary { facets: Facets; runs: RunSummary[] }
export interface DatasetSummary extends NodeRef { producers: NodeRef[]; consumers: NodeRef[]; updated: string | null }
export interface ColumnRef extends NodeRef { field: string }
export interface Dataset extends DatasetSummary { facets: Facets; columns: Record<string, ColumnRef[]> }

export interface RunEventRef { seq: number; eventType: State; eventTime: string; event: Record<string, unknown> }
export interface Run extends RunSummary { job: NodeRef; parent: string | null; facets: Facets; inputs: NodeRef[]; outputs: NodeRef[]; events: RunEventRef[] }

export type Kind = "job" | "dataset";
export interface GraphNode { id: string; type: Kind | "column"; namespace: string; name: string; field?: string; state?: State }
export interface GraphEdge { from: string; to: string }
export interface Graph { nodes: GraphNode[]; edges: GraphEdge[]; truncated: boolean }

export interface SearchHit extends NodeRef { type: Kind; state?: State; updated: string | null }
