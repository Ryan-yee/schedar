import { type PointerEvent as ReactPointerEvent, type RefObject } from 'react';
import type { DagDefinition, DagNodeMode, ExecutorType } from '../../types/api';
import {
  computeBezierEdgePath,
  EXECUTOR_LABELS,
  NODE_HEIGHT,
  NODE_WIDTH,
} from '../../utils/dag';
import { IconPlus } from '../Icons';
import { type DragState, edgeColor, EXECUTOR_TYPES, truncateText } from './types';

interface DagCanvasProps {
  svgRef: RefObject<SVGSVGElement | null>;
  dag: DagDefinition;
  positions: Record<string, { x: number; y: number }>;
  pan: { x: number; y: number };
  zoom: number;
  drag: DragState | null;
  selectedNodeKey: string | null;
  selectedEdgeIdx: number | null;
  onAddNode: (executorType: ExecutorType, mode?: DagNodeMode) => void;
  onLoadTemplate: (kind: 'mapreduce' | 'linear') => void;
  onSvgPointerDown: (ev: ReactPointerEvent<SVGSVGElement>) => void;
  onSvgPointerMove: (ev: ReactPointerEvent<SVGSVGElement>) => void;
  onSvgPointerUp: (ev: ReactPointerEvent<SVGSVGElement>) => void;
  onSelectNode: (nodeKey: string) => void;
  onSelectEdge: (edgeIdx: number) => void;
  onStartNodeDrag: (nodeKey: string, clientX: number, clientY: number, origX: number, origY: number) => void;
  onStartConnect: (fromKey: string, clientX: number, clientY: number) => void;
  onZoomChange: (nextZoom: number) => void;
  onResetView: () => void;
}

export function DagCanvas({
  svgRef,
  dag,
  positions,
  pan,
  zoom,
  drag,
  selectedNodeKey,
  selectedEdgeIdx,
  onAddNode,
  onLoadTemplate,
  onSvgPointerDown,
  onSvgPointerMove,
  onSvgPointerUp,
  onSelectNode,
  onSelectEdge,
  onStartNodeDrag,
  onStartConnect,
  onZoomChange,
  onResetView,
}: DagCanvasProps) {
  return (
    <>
      <aside className="dag-palette">
        <div className="dag-section-label">Add Node</div>
        {EXECUTOR_TYPES.map((et) => (
          <button
            key={et}
            type="button"
            className="dag-palette-btn"
            onClick={() => onAddNode(et, 'normal')}
          >
            <IconPlus size={12} />
            <span>{EXECUTOR_LABELS[et]}</span>
          </button>
        ))}
        <button
          type="button"
          className="dag-palette-btn accent"
          onClick={() => onAddNode('shell', 'dynamic_map')}
        >
          <IconPlus size={12} />
          <span>Dynamic Map</span>
        </button>

        <div className="dag-section-label" style={{ marginTop: 14 }}>
          Templates
        </div>
        <button
          type="button"
          className="dag-palette-btn"
          onClick={() => onLoadTemplate('mapreduce')}
        >
          Dynamic MapReduce
        </button>
        <button
          type="button"
          className="dag-palette-btn"
          onClick={() => onLoadTemplate('linear')}
        >
          Linear 2-Step
        </button>
      </aside>

      <div className="dag-canvas-wrap">
        <svg
          ref={svgRef}
          className="dag-svg"
          onPointerDown={onSvgPointerDown}
          onPointerMove={onSvgPointerMove}
          onPointerUp={onSvgPointerUp}
          onPointerLeave={onSvgPointerUp}
        >
          <defs>
            <pattern id="dag-grid" width="22" height="22" patternUnits="userSpaceOnUse">
              <circle cx="1.5" cy="1.5" r="1" fill="var(--line)" />
            </pattern>
            <marker
              id="dag-arrow"
              viewBox="0 0 10 10"
              refX="9"
              refY="5"
              markerWidth="7"
              markerHeight="7"
              orient="auto-start-reverse"
            >
              <path d="M 0 1.5 L 10 5 L 0 8.5 z" fill="var(--line-strong)" />
            </marker>
            <marker
              id="dag-arrow-accent"
              viewBox="0 0 10 10"
              refX="9"
              refY="5"
              markerWidth="7"
              markerHeight="7"
              orient="auto-start-reverse"
            >
              <path d="M 0 1.5 L 10 5 L 0 8.5 z" fill="var(--accent)" />
            </marker>
          </defs>
          <rect width="100%" height="100%" fill="url(#dag-grid)" data-bg="1" />

          <g transform={`translate(${pan.x}, ${pan.y}) scale(${zoom})`}>
            {dag.edges.map((edge, idx) => {
              const fromPos = positions[edge.from];
              const toPos = positions[edge.to];
              if (!fromPos || !toPos) return null;
              const { path, midX, midY } = computeBezierEdgePath(fromPos, toPos);
              const isSelected = selectedEdgeIdx === idx;
              const badge =
                edge.expr?.trim() || (edge.condition !== 'on_success' ? edge.condition : '');
              return (
                <g
                  key={`${edge.from}->${edge.to}-${idx}`}
                  className="dag-edge-group"
                  onClick={(ev) => {
                    ev.stopPropagation();
                    onSelectEdge(idx);
                  }}
                >
                  <path d={path} fill="none" stroke="transparent" strokeWidth={14} />
                  <path
                    d={path}
                    fill="none"
                    stroke={edgeColor(edge.condition, isSelected)}
                    strokeWidth={isSelected ? 2.4 : 1.75}
                    markerEnd={isSelected ? 'url(#dag-arrow-accent)' : 'url(#dag-arrow)'}
                  />
                  {badge ? (
                    <g transform={`translate(${midX}, ${midY})`}>
                      <rect
                        x={-38}
                        y={-10}
                        width={76}
                        height={20}
                        rx={10}
                        fill="var(--bg-2)"
                        stroke={edgeColor(edge.condition, isSelected)}
                        strokeWidth={1}
                      />
                      <text
                        textAnchor="middle"
                        dominantBaseline="middle"
                        className="dag-edge-label"
                      >
                        {truncateText(badge, 12)}
                      </text>
                    </g>
                  ) : null}
                </g>
              );
            })}

            {drag?.kind === 'connect' && positions[drag.fromKey] ? (
              <path
                d={
                  computeBezierEdgePath(positions[drag.fromKey], {
                    x: drag.cursorX,
                    y: drag.cursorY - NODE_HEIGHT / 2,
                  }).path
                }
                fill="none"
                stroke="var(--accent)"
                strokeWidth={2}
                strokeDasharray="6 4"
                pointerEvents="none"
              />
            ) : null}

            {dag.nodes.map((node) => {
              const pos = positions[node.key] ?? { x: 40, y: 40 };
              const isSelected = selectedNodeKey === node.key;
              const isMap = node.mode === 'dynamic_map';
              return (
                <g
                  key={node.key}
                  data-node-key={node.key}
                  transform={`translate(${pos.x}, ${pos.y})`}
                  className={`dag-node${isSelected ? ' selected' : ''}${isMap ? ' is-map' : ''}`}
                  onPointerDown={(ev) => {
                    if ((ev.target as Element).getAttribute('data-port')) return;
                    ev.stopPropagation();
                    onSelectNode(node.key);
                    onStartNodeDrag(node.key, ev.clientX, ev.clientY, pos.x, pos.y);
                  }}
                >
                  <rect width={NODE_WIDTH} height={NODE_HEIGHT} rx={10} className="dag-node-rect" />
                  <text x={14} y={24} className="dag-node-title">
                    {truncateText(node.label || node.key, 20)}
                  </text>
                  <text x={14} y={42} className="dag-node-key">
                    {truncateText(node.key, 24)}
                  </text>
                  <g transform={`translate(14, ${NODE_HEIGHT - 22})`}>
                    <rect width={54} height={16} rx={4} className="dag-chip-bg" />
                    <text x={27} y={11} textAnchor="middle" className="dag-chip-text">
                      {EXECUTOR_LABELS[node.executor_type]}
                    </text>
                  </g>
                  {node.mode !== 'normal' ? (
                    <g transform={`translate(74, ${NODE_HEIGHT - 22})`}>
                      <rect
                        width={node.mode === 'dynamic_map' ? 92 : 64}
                        height={16}
                        rx={4}
                        className={isMap ? 'dag-chip-map-bg' : 'dag-chip-bg'}
                      />
                      <text
                        x={node.mode === 'dynamic_map' ? 46 : 32}
                        y={11}
                        textAnchor="middle"
                        className={isMap ? 'dag-chip-map-text' : 'dag-chip-text'}
                      >
                        {node.mode === 'dynamic_map'
                          ? `map ×${node.map_config?.max_concurrency ?? 10}`
                          : node.mode}
                      </text>
                    </g>
                  ) : null}

                  {/* Input port */}
                  <circle
                    cx={0}
                    cy={NODE_HEIGHT / 2}
                    r={6}
                    data-port="in"
                    data-node-key={node.key}
                    className="dag-port"
                  />
                  {/* Output port */}
                  <circle
                    cx={NODE_WIDTH}
                    cy={NODE_HEIGHT / 2}
                    r={6}
                    data-port="out"
                    className="dag-port dag-port-out"
                    onPointerDown={(ev) => {
                      ev.stopPropagation();
                      onStartConnect(node.key, ev.clientX, ev.clientY);
                    }}
                  />
                </g>
              );
            })}
          </g>
        </svg>

        <div className="dag-zoom-controls">
          <button
            type="button"
            className="btn btn-sm"
            onClick={() => onZoomChange(Math.max(0.4, Number((zoom - 0.1).toFixed(2))))}
          >
            −
          </button>
          <span className="mono">{Math.round(zoom * 100)}%</span>
          <button
            type="button"
            className="btn btn-sm"
            onClick={() => onZoomChange(Math.min(2, Number((zoom + 0.1).toFixed(2))))}
          >
            +
          </button>
          <button type="button" className="btn btn-sm" onClick={onResetView}>
            Reset
          </button>
        </div>
      </div>
    </>
  );
}
