/**
 * Where the sections of the old Query Syntax page (/docs/syntax/query-syntax) moved when the
 * Language docs were split into topic pages. Old ids that still exist on the Syntax page stay
 * there; MovedAnchors sends the others to these pages.
 */
const RC = '/docs/syntax/rows-and-columns';
const EX = '/docs/syntax/expressions';
const AG = '/docs/syntax/aggregation';
const JO = '/docs/syntax/joins';
const DM = '/docs/syntax/data-models';
const ST = '/docs/syntax/statements';
const IX = '/docs/syntax';
const HOW = '/docs/syntax/how-queries-work';

export const querySyntaxAnchors: Record<string, string> = {
  'quick-navigation': IX,
  'operator-quick-reference': `${IX}#at-a-glance`,
  'core-operators-at-a-glance': `${IX}#at-a-glance`,
  'typical-flow-of-a-wvlet-query': `${HOW}#every-operator-takes-a-table-and-returns-a-table`,
  'relational-operators': `${HOW}#every-operator-takes-a-table-and-returns-a-table`,
  'data-source-operators': `${IX}#read-data`,
  'catalog-discovery': `${IX}#list-the-catalog`,
  'reading-data': `${IX}#read-data`,
  'filtering--selection': `${IX}#filter-and-select-rows`,
  'column-operations': `${IX}#change-columns`,
  'aggregation--grouping': `${IX}#group-and-aggregate`,
  'common-aggregation-functions': `${AG}#aggregate-functions`,
  'joining--combining-data': `${IX}#combine-tables`,
  'sorting--transformation': `${IX}#sort-and-transform-rows`,
  'advanced-operations': `${IX}#test-and-debug`,
  'update-operations': `${IX}#write-data`,
  'table-management': `${IX}#manage-tables-and-schemas`,
  'inspection-commands': `${ST}#inspect-a-query`,
  comments: `${ST}#write-comments`,
  'single-line-comments---': `${ST}#write-comments`,
  'documentation-comments----': `${DM}#document-a-model`,
  'customer-analysis-model': `${DM}#document-a-model`,
  expressions: EX,
  'variable-definition': `${DM}#name-a-value-or-a-table-with-val`,
  'table-variable-constants': `${DM}#name-a-value-or-a-table-with-val`,
  'for-loops': `${ST}#for-loops`,
  'string-concatenation': `${EX}#concatenate-strings`,
  'conditional-expressions': `${EX}#conditions`,
  'if-expression': `${EX}#choose-a-value-with-if-and-case`,
  'case-expression': `${EX}#choose-a-value-with-if-and-case`,
  'string-expressions': `${EX}#concatenate-strings`,
  'array-expressions': `${EX}#arrays-maps-and-structs`,
  'map-expressions': `${EX}#arrays-maps-and-structs`,
  'structrow-expressions': `${EX}#arrays-maps-and-structs`,
  'lambda-expression': `${EX}#transform-arrays-with-lambdas`,
  examples: IX,
  'show-tables': `${ST}#list-tables-schemas-and-catalogs`,
  'show-schemas': `${ST}#list-tables-schemas-and-catalogs`,
  'show-catalogs': `${ST}#list-tables-schemas-and-catalogs`,
  from: `${RC}#read-data-with-from`,
  'raw-sql-statements': `${RC}#read-the-result-of-raw-sql`,
  where: `${RC}#keep-rows-with-where`,
  count: `${AG}#count-rows-with-count`,
  add: `${RC}#add`,
  'add-to-left': `${RC}#add`,
  select: `${RC}#select`,
  rename: `${RC}#exclude-rename-and-shift`,
  exclude: `${RC}#exclude-rename-and-shift`,
  shift: `${RC}#exclude-rename-and-shift`,
  'group-by': `${AG}#group-by-keeps-the-keys-agg-adds-to-them`,
  'basic-grouping': `${AG}#group-by-without-agg`,
  'referencing-grouping-keys': `${AG}#refer-to-grouping-keys`,
  agg: `${AG}#group-by-keeps-the-keys-agg-adds-to-them`,
  'basic-aggregations': `${AG}#group-by-keeps-the-keys-agg-adds-to-them`,
  'available-aggregation-functions': `${AG}#aggregate-functions`,
  'filtering-groups-having-clause': `${AG}#filter-groups-with-where-after-agg`,
  'multiple-grouping-with-complex-aggregations': `${AG}#aggregate-functions`,
  'using-aggregations-without-group-by': `${AG}#aggregate-every-row`,
  'practical-example-sales-analysis': `${AG}#aggregate-functions`,
  limit: `${RC}#sort-and-limit-rows`,
  'order-by': `${RC}#sort-and-limit-rows`,
  join: JO,
  'basic-join-inner-join': `${JO}#inner-join`,
  'left-join': `${JO}#left-join`,
  'right-join': `${JO}#right-join`,
  'cross-join': `${JO}#cross-join`,
  'join-with-multiple-conditions': `${JO}#write-the-join-condition`,
  'combining-joins-with-other-operators': `${JO}#chain-joins-and-other-operators`,
  'multiple-joins': `${JO}#chain-joins-and-other-operators`,
  'self-join': `${JO}#name-the-inputs-when-column-names-collide`,
  'column-names-both-inputs-have': `${JO}#name-the-inputs-when-column-names-collide`,
  concat: `${JO}#stack-rows-with-concat`,
  dedup: `${RC}#remove-duplicate-rows-with-dedup`,
  intersect: `${JO}#compare-rows-with-intersect-and-except`,
  except: `${JO}#compare-rows-with-intersect-and-except`,
  pivot: `${AG}#turn-values-into-columns-with-pivot`,
  unpivot: `${AG}#turn-columns-into-rows-with-unpivot`,
  sample: `${RC}#sample-rows`,
  'rendezvous-sampling': `${RC}#rendezvous-sampling`,
  'at-most-k-rows-per-key': `${RC}#at-most-k-rows-per-key`,
  with: `${DM}#name-a-subquery-with-with`,
  'common-query-patterns': IX,
  'filter--group--aggregate': `${AG}#filter-groups-with-where-after-agg`,
  'join--filter--select': `${JO}#join-a-query-not-only-a-table`,
  'pivot--aggregate': `${AG}#turn-values-into-columns-with-pivot`,
  'multiple-ctes--complex-analysis': `${DM}#name-a-subquery-with-with`,
  'duration-queries--filter-by-time-ranges': `${EX}#durations`,
  'basic-duration-filtering': `${EX}#durations`,
  'duration-syntax': `${EX}#duration-reference`,
  'common-duration-filtering-patterns': `${EX}#duration-reference`,
};

/** Where the sections of the old Data Models page moved within it, or to Declaring Types. */
export const dataModelsAnchors: Record<string, string> = {
  'defining-data-models': `${DM}#define-a-model`,
  'sharing-models-across-files': `${DM}#define-a-model`,
  'declaring-table-schemas': '/docs/syntax/types#declaring-table-schemas',
  'traits-method-interfaces': '/docs/syntax/types#traits-method-interfaces',
  'table-vs-trait-vs-type': '/docs/syntax/types#table-vs-trait-vs-type',
  'composing-declarations-with-mixins': '/docs/syntax/types#composing-declarations-with-mixins',
};

/**
 * Ids on /docs/syntax: the Syntax page took over that URL from How a Wvlet query works, whose
 * sections moved to /docs/syntax/how-queries-work, and /docs/syntax/query-syntax redirects here.
 */
export const syntaxIndexAnchors: Record<string, string> = {
  ...querySyntaxAnchors,
  'how-a-wvlet-query-works': HOW,
  'every-operator-takes-a-table-and-returns-a-table': HOW,
  'each-line-sees-only-the-line-above': HOW,
  'look-at-any-line-with-describe': HOW,
  'write-operators-in-lower-case-one-step-per-line': HOW,
  'current-input': HOW,
  'where-to-go-next': HOW,
};
