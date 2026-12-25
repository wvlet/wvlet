const FLOW = '/docs/syntax/flow';

/**
 * Sections of the flow page that were renamed or merged when it was rewritten to teach one concept
 * at a time; links to their old ids land on the section that now covers them.
 */
export const flowAnchors: Record<string, string> = {
  'from-queries-to-data-flows': '/docs/syntax/pipelines',
  'flow-definition': `${FLOW}#stage-definition`,
  'configuration-blocks': `${FLOW}#stage-configuration`,
  'combining-parameters-and-configuration': `${FLOW}#flow-scheduling`,
  'error-handling': `${FLOW}#stage-triggers`,
  cleanup: `${FLOW}#stage-triggers`,
  'boolean-operators': `${FLOW}#stage-triggers`,
  'success-dependencies': `${FLOW}#flow-dependencies`,
  'error-and-cleanup-flows': `${FLOW}#flow-dependencies`,
  'binding-flow-parameters': `${FLOW}#flow-with-parameters`,
  'state-reference': `${FLOW}#stage-execution-model`,
};
