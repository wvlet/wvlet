---
sidebar_label: Wvlet Grammar
---

# Language grammar

This page describes the grammar of the Wvlet query language in an ANTLR-style notation, for contributors working on the parser.

The grammar follows the parser as of the current release. The parser, [`WvletParser.scala`](https://github.com/wvlet/wvlet/blob/main/wvlet-lang/src/main/scala/wvlet/lang/compiler/parser/WvletParser.scala), is the source of truth: where this page and the parser disagree, the parser is right.

Words in quotes that are not keywords in `WvletToken.scala`, such as `table`, `reshape`, `transaction`, `until`, `at`, `version`, `cast`, and `seed`, are soft keywords: the parser matches them only in the positions shown here, and they remain plain identifiers elsewhere.

## Lexical elements

```antlr4
qualifiedId: identifier ('.' identifier)* ('.' '*')?

identifier  : IDENTIFIER
            | BACKQUOTED_IDENTIFIER
            | backquoteInterpolation  # s`...${expr}...`
            | DOUBLE_QUOTED_STRING     # "name"
            | INTEGER_VALUE            # digit identifier, e.g. _.1
            | '_'
            | '*'
            | keyword                  # keywords can be used as identifiers where an identifier is expected
IDENTIFIER  : (LETTER | '_' | '$') (LETTER | DIGIT | '_')*
BACKQUOTED_IDENTIFIER: '`' (~'`')+ '`'
// All keywords (TokenType.Keyword in WvletToken.scala). Non-reserved keywords
// (count, concat, flow, stage, route, fork, merge, depends, wait, activate, activity,
// each, end, call) can also start an expression
keyword    : 'from' | 'select' | 'agg' | 'where' | 'group' | 'by' | ...

stringLiteral   : SINGLE_QUOTED_STRING | DOUBLE_QUOTED_STRING | TRIPLE_QUOTED_STRING

strInterpolation: IDENTIFIER '"' stringPart* '"'          # e.g. sql"...", json"..."
                | IDENTIFIER '"""' stringPart* '"""'      # triple quotes string
backquoteInterpolation: 's' '`' stringPart* '`'
stringPart      : STRING_PART | '${' expression '}'

lineComment: '--' ~[\r\n]*
docComment : '---' .*? '---'
```

## Statements

```antlr4
program   : packageDef | statements
packageDef: 'package' qualifiedId statements

statements: (statement | ';')*
statement : importStatement
          | importDatabase
          | query
          | typeDef
          | tableDef
          | traitDef
          | extendDef
          | modelDef
          | defStatement
          | valDef
          | flowDef
          | runFlowStatement
          | callToolStatement
          | forLoop
          | transactionBlock
          | showCommand
          | executeCommand
          | 'describe' relationPrimary
          | 'explain' 'analyze'? (query | strInterpolation)   # sql"..." for raw SQL
          | useStatement
          | createStatement
          | dropStatement
          | renameStatement
          | reshapeStatement
          | restoreStatement
          | 'truncate' qualifiedId
          | saveBlockStatement
          | privilegeStatement
          | workspaceStatement
          | advanceStatement

importStatement: 'import' importRef
importRef      : qualifiedId ('.' '*')?
               | qualifiedId 'as' identifier

// The alias defaults to the last path segment without a database file extension
importDatabase : 'import' 'database'? stringLiteral ('as' identifier)? saveOptions?

useStatement: 'use' stringLiteral ('as' identifier)? saveOptions?   # same as import database
            | 'use' 'schema'? qualifiedId
            | 'use' 'connector' qualifiedId
            | 'use' 'database' identifier
            | 'use' 'device' identifier
            | 'use' 'branch' identifier

createStatement: 'create' 'schema' qualifiedId ('in' stringLiteral)? ifNotExists? saveOptions?
               | 'create' 'database' stringLiteral ('as' identifier)? ifNotExists? saveOptions?
               | 'create' 'table' qualifiedId ifNotExists?
               | 'create' 'or' 'replace' 'table' qualifiedId
               | 'create' 'table' qualifiedId 'clone' qualifiedId tablePin?
               | 'create' 'snapshot' identifier
               | 'create' 'branch' identifier ('at' 'version' INTEGER_VALUE)?
               | 'create' 'workspace' qualifiedId ifNotExists? workspaceOptions?
               | 'create' 'subscription' identifier ('on' qualifiedId (',' qualifiedId)*)? saveOptions?

dropStatement: 'drop' 'schema' qualifiedId ifExists? saveOptions?   # with cascade: true
             | 'drop' 'table' qualifiedId ifExists?
             | 'drop' 'view' qualifiedId ifExists?
             | 'drop' 'branch' identifier
             | 'drop' 'workspace' qualifiedId ifExists?
             | 'drop' 'subscription' identifier

ifNotExists: 'if' 'not' 'exists'
ifExists   : 'if' 'exists'

renameStatement: 'rename' ('table' | 'schema') qualifiedId 'to' qualifiedId

reshapeStatement: 'reshape' qualifiedId '{' reshapeOp* '}'
reshapeOp       : 'add' identifier ':' dataType
                | 'rename' identifier 'as' identifier
                | 'exclude' identifier
                | 'cast' identifier 'as' dataType
                | 'set' identifier 'not' 'null'
                | 'set' identifier '=' expression
                | 'drop' identifier 'not' 'null'
                | 'drop' identifier 'default'

restoreStatement: 'restore' 'table' qualifiedId tablePin? ('as' qualifiedId)?

privilegeStatement: 'grant' privilege (',' privilege)* 'on' securable 'to' grantee
                  | 'revoke' privilege (',' privilege)* 'on' securable 'from' grantee
privilege : 'all' 'privileges'? | identifier
securable : ('catalog' | 'database' | 'schema' | 'table' | 'connection' | 'org' | 'project'
            | 'machine' | 'location') qualifiedId
grantee   : ('user' | 'group' | 'org') (identifier | stringLiteral)

// Files of a workspace, and merges of branches
workspaceStatement: 'put' stringLiteral 'to' qualifiedId ('/' stringLiteral)? workspaceOptions?
                  | 'remove' workspacePath (',' workspacePath)* workspaceOptions?
                  | 'merge' 'branch' identifier ('into' identifier)? workspaceOptions?
                  | 'resolve' workspacePath 'using' ('ours' | 'theirs' | 'base' | stringLiteral) workspaceOptions?
                  | 'abort' 'merge' stringLiteral?
                  | 'revert' 'changeset' changeset workspaceOptions?
                  | 'cherry-pick' 'changeset' changeset ('from' 'branch' identifier)? workspaceOptions?
                  | 'rebase' 'branch' identifier 'onto' identifier ('as' identifier)?
workspaceOptions  : 'with' saveOption (',' saveOption)*    # no trailing comma
workspacePath     : qualifiedId '/' stringLiteral
changeset         : INTEGER_VALUE ('.' INTEGER_VALUE)?    # a version, and a transaction in it

advanceStatement: 'advance' 'subscription' identifier 'to' 'version' INTEGER_VALUE

// Block forms of the save and append operators
saveBlockStatement: 'save' 'to' updateTarget ifNotExists? saveOptions? '{' queryBody '}'
                  | 'save' 'as' 'view' qualifiedId '{' queryBody '}'
                  | 'append' 'to' updateTarget (appendColumns? appendKeys? | appendKeys mergeClause+) '{' queryBody '}'

// The loop runs over an array value or the first column of a query result.
// The 'until' expression is a sub-query, e.g. (from ...)
forLoop: 'for' identifier 'in' expression ('until' expression)? '{' statements '}'

// Transaction blocks don't nest
transactionBlock: 'transaction' '{' statements '}'

showCommand: 'show' ('models' | 'tables' | 'schemas' | 'databases' | 'columns') ('in' qualifiedId)? queryBlock*
           | 'show' ('versions' | 'log') 'in' qualifiedId queryBlock*
           | 'show' 'diff' 'in' qualifiedId 'from' 'version' INTEGER_VALUE ('to' 'version' INTEGER_VALUE)? queryBlock*
           | 'show' 'grants' ('on' securable | 'to' grantee)? queryBlock*
           | 'show' showType queryBlock*
           | 'show' 'createView' primaryExpression queryBlock*
           | 'show' 'query' primaryExpression
// The remaining ShowType names
showType   : 'catalogs' | 'functions' | 'createTable' | 'createSchema' | 'createMaterializedView'
           | 'createFunction' | 'stats' | 'branches' | 'subscriptions' | 'currentRoles' | 'roleGrants'
           | 'session'

executeCommand: 'execute' expression
```

## Definitions

```antlr4
modelDef   : 'model' identifier modelParams? (':' identifier)? typeExtends? ('in' identifier)? configBlock?
             '=' '{' modelBody
modelBody  : query '}'
modelParams: '(' defParam (',' defParam)* ')'

typeDef    : 'type' identifier typeParams? context? typeExtends? ('=' '{' typeElem* '}')?
typeParams : '[' typeParam (',' typeParam)* ']'
typeParam  : INTEGER_VALUE                     # e.g. decimal[15, 2]
           | identifier ('of' identifier)?
typeExtends: 'extends' identifier (',' identifier)*
typeElem   : funDef | fieldDef

// A stored relation's shape, read by `create table`
tableDef   : 'table' identifier context? typeExtends? '=' '{' typeElem* '}'
           | 'table' identifier context? 'like' identifier
// A trait has def members only, and its context names a dialect
traitDef   : 'trait' identifier typeParams? context? typeExtends? ('=' '{' funDef* '}')?
extendDef  : 'extend' qualifiedId 'as' identifier '[' dataType ']' '=' '{' funDef* '}'

// Field constraints must be on the same line as the field
fieldDef        : identifier ':' identifier typeParams? fieldConstraint*
fieldConstraint : '=' expression
                | 'not' 'null'
                | 'primary' 'key'
                | 'unique'

// A context is a dialect name (in duckdb) or a table location (in catalog.schema)
context    : 'in' contextItem (',' contextItem)*
contextItem: identifier ('.' identifier)?

funDef     : 'def' funName defParams? context? (':' dataType)? ('=' funBody)?
funBody    : 'native' | expression
funName    : identifier | symbol
symbol     : '+' | '-' | '*' | '/' | '%' | '&' | '=' | '!=' | '<' | '<=' | '>' | '>='
defParams  : '(' (defParam (',' defParam)*)? ')'
defParam   : identifier ':' dataType '*'? ('=' expression)?   # '*' for variable-length arguments

// A top-level def whose body starts with a query operator
// (where, select, group, order, limit, agg, add, exclude, shift, rename, pivot, unpivot, test)
// defines a partial query, applied with `apply name` or `apply name(args)` (`apply` may be `|` or omitted)
// Only a top-level def has a script, run by `native '<path>'`, or returns rows, `: (name: type, ...)`
defStatement: 'def' funName defParams? context? (':' (dataType | rowType))? ('=' defBody)?
            | 'def' funName defParams? context? '=' queryBlock+
defBody     : 'native' stringLiteral? | expression
rowType     : '(' identifier ':' dataType (',' identifier ':' dataType)* ')'

valDef     : 'val' identifier (':' identifier)? '=' expression
           | 'val' identifier '(' namedType (',' namedType)* ')' '=' expression   # table value, e.g. val t(id, name) = [...]
```

## Flows

```antlr4
flowDef      : 'flow' identifier flowCondition? defParams? configBlock? '=' '{' (stageDef ';'*)* '}'
flowCondition: 'depends' 'on' identifier
             | 'if' identifier '.' ('failed' | 'done')

stageDef     : 'stage' identifier ('if' stageTrigger)? configBlock? ('in' identifier)? '=' stageInput
               ('depends' 'on' identifier (',' identifier)*)?
stageInput   : querySingle update?              # starts with 'from'; update is save to or append to
             | 'merge' identifier (',' identifier)* ('on' expression)? ('|' queryBlock+)?
             | shellCommand
             | relation
             | /* empty, when followed by 'depends' */
stageTrigger : stageTrigger 'or' stageTrigger
             | stageTrigger 'and' stageTrigger
             | '(' stageTrigger ')'
             | identifier '.' ('failed' | 'done')

configBlock  : 'with' '{' (configItem (';' | ',')*)* '}'
configItem   : identifier ':' configValue
configValue  : 'activate' '(' expression (',' activateParam)* ')'
             | INTEGER_VALUE durationUnit          # duration, e.g. 5m
             | expression
durationUnit : 'ms' | 's' | 'm' | 'h' | 'd'

runFlowStatement : 'run' 'flow' identifier ('(' functionArg (',' functionArg)* ')')? queryBlock*
callToolStatement: 'call' (identifier '.')? identifier '(' (activateParam (',' activateParam)*)? ')' queryBlock*

activateParam: identifier ':' expression
             | identifier '=' expression
             | expression
```

## Queries

```antlr4
// top-level query
query      : queryBody update?
queryBody  : querySingle queryBlock*
// A rule for sub queries
querySingle: 'from' relation (',' relation)* queryBlock*
           | selectExpr queryBlock*
           // For braced query, do not continue queryBlock for disambiguation
           | '{' queryBody '}'
           | withQuery

withQuery : ('with' withAlias 'as' ('{' queryBody '}' | arrayValue))+ queryBody
withAlias : identifier ('(' namedType (',' namedType)* ')')?

tableAlias: identifier ('(' namedType (',' namedType)* ')')?
namedType : identifier (':' dataType)?   // column alias (: type)

// relation that can be used after 'from', 'join', 'intersect', 'except', etc.
relation       : relationPrimary ('in' identifier)? ('as' tableAlias)?   # 'in <connector>' only after sql"..."
relationPrimary: qualifiedId '(' (functionArg (',' functionArg)*)? ')'    # table function
               | qualifiedId tablePin?                                    # table reference
               | querySingle                                                # starting with 'from', 'select', or '{'
               | stringLiteral                                            # file scan
               | strInterpolation                                         # sql"..." raw SQL, json"..." raw JSON
               | backquoteInterpolation                                   # table name
               | arrayValue
arrayValue     : '[' (array (',' array)* ','?)? ']'

tablePin: 'at' 'version' INTEGER_VALUE
        | 'at' 'snapshot' identifier
        | 'at' 'branch' identifier

update       : 'save' 'to' updateTarget ifNotExists? saveOptions?
             | 'save' 'as' 'view' qualifiedId
             | 'append' 'to' updateTarget (appendColumns? appendKeys? | appendKeys mergeClause+)
             | 'delete'
             | 'update' assignment (',' assignment)*
updateTarget : qualifiedId | stringLiteral
appendColumns: '(' (identifier (',' identifier)*)? ')'
appendKeys   : 'on' identifier (',' identifier)*
mergeClause  : 'when' ('matched' | 'missing') ('and' expression)? 'then' ('update' assignment (',' assignment)* | 'delete')
             | 'when' 'unmatched' ('and' expression)? 'then' 'insert' (assignment (',' assignment)*)?
assignment   : identifier '=' expression
saveOptions  : 'with' saveOption (',' saveOption)* ','?
saveOption   : identifier ':' expression
```

`delete` and `update` require the query to be a single table or file reference followed only by filtering operators.

## Relational operators

```antlr4
queryBlock: '|' queryBlock  // pipe operator for explicit split
          | joinExpr
          | 'where' booleanExpression
          | selectExpr
          | 'group' 'by' groupByItemList
          | 'agg' selectItems
          | 'count'
          | 'pivot' 'on' pivotItem (',' pivotItem)* ','?
               ('group' 'by' groupByItemList)?
          | 'unpivot' unpivotItem
          | 'limit' expression
          | 'order' 'by' sortItem (',' sortItem)*
          | 'add' ('to' ('left' | 'right'))? selectItems
          | 'exclude' identifier (',' identifier)* ','?
          | 'rename' identifier 'as' identifier (',' identifier 'as' identifier)*
          | 'shift' ('to' ('left' | 'right'))? identifier (',' identifier)* ','?
          | 'cast' 'as' qualifiedId
          | 'test' testExpr
          | 'sample' sampleExpr
          | 'concat' ('{' queryBody '}' | queryBody)
          | ('intersect' | 'except') 'all'? 'from'? relation
          | 'dedup'
          | 'describe'
          | 'debug' '{' (queryBlock | update)* '}'                              # any update but 'update'
          | flowOp
          | 'apply'? identifier ('(' (functionArg (',' functionArg)*)? ')')?   # partial query application

selectExpr: 'select' 'distinct'? selectItems
          | 'select' 'as' identifier

joinExpr    : 'asof'? joinType? 'join' relation joinCriteria?
            | 'asof'? 'cross' 'join' relation
joinType    : 'inner' | 'left' | 'right' | 'full'
joinCriteria: 'on' booleanExpression
            // using equi join keys
            | 'on' identifier (',' identifier)*

groupByItemList: groupByItem (',' groupByItem)* ','?
groupByItem    : selectItem

selectItems: selectItem (',' selectItem)* ','?
selectItem : identifier '=' expression
           | expression ('as' identifier)?

testExpr: expression

sampleExpr: sampleSize
          | samplingMethod '(' sampleSize ')'
          | 'rendezvous' '(' sampleSize (',' 'seed' '=' '-'? INTEGER_VALUE)? ')' 'by' expression (',' expression)*
samplingMethod: 'reservoir' | 'system' | 'bernoulli'
sampleSize: INTEGER_VALUE '%'?    # row count or percentage
          | DECIMAL_VALUE '%'

sortItem: expression ('asc' | 'desc')? ('nulls' ('first' | 'last'))?

pivotItem: identifier ('in' '(' literal (',' literal)* ')')?

unpivotItem: identifier? 'for' identifier 'in' '(' identifier (',' identifier)* ')'

flowOp: 'route' ('by' expression)? '{' (routeCase ';'*)* '}'
      | 'fork' '{' (stageDef ';'*)* '}'
      | 'wait' '(' configValue ')'               # a duration, e.g. wait(5m)
      | 'wait' 'until' expression
      | 'activate' '(' expression (',' activateParam)* ')'
      | 'activity' expression
      | 'for' 'each' expression ('activity' expression | shellCommand)
      | 'end' '(' ')'
      | '->' identifier    # jump to a flow
shellCommand: strInterpolation                  # sh"...", only in a stage
routeCase: 'case' expression '->' identifier   # with 'by', an integer case is a percentage
         | 'else' '->' identifier
```

## Expressions

```antlr4
// Precedence from low to high: or, and, not, comparison, +/-, * / %, unary +/-
expression        : booleanExpression
booleanExpression : booleanExpression 'or' booleanExpression
                  | booleanExpression 'and' booleanExpression
                  | ('!' | 'not') valueExpression
                  | valueExpression
valueExpression   : ('-' | '+') valueExpression
                  | primaryExpression
                  | valueExpression arithmeticOperator valueExpression
                  | valueExpression comparisonOperator valueExpression
                  | valueExpression 'not'? 'in' '(' valueExpression (',' valueExpression)* ')'
                  | valueExpression 'not'? 'like' valueExpression ('escape' valueExpression)?
                  | valueExpression 'between' valueExpression 'and' valueExpression
                  | valueExpression 'should' 'not'? ('be' 'exactly'? | 'contain') booleanExpression   # test assertion

arithmeticOperator: '+' | '-' | '*' | '/' | '%'
comparisonOperator: '=' | '!=' | 'is' | 'is' 'not' | '<' | '<=' | '>' | '>='

// Expression that can be chained with '.' operator
primaryExpression : 'this'
                  | '_'
                  | literal
                  | 'case' expression? whenExpr+ elseExpr?                        # case-when
                  | 'if' booleanExpression 'then' expression 'else' expression    # if-then-else
                  | 'exists' '{' queryBody '}'
                  | 'from' relation queryBlock*                                   # subquery
                  | '{' queryBody '}'                                             # subquery, starting with 'from'
                  | '(' expression ')'                                            # parenthesized expression
                  | '(' expression (',' expression)+ ')'                          # row
                  | array
                  | '{' (structField (',' structField)*)? '}'                     # struct
                  | '{' array (',' array)* ','? '}'                               # rows in any order, after 'should be'
                  | 'map' '{' (mapEntry (',' mapEntry)*)? '}'                     # map value
                  | strInterpolation                                              # s"..." or sql"..."
                  | ('cast' | 'try_cast') '(' expression 'as' dataType ')'
                  | lambdaExpr
                  | identifier
                  | primaryExpression '.' identifier
                  | primaryExpression '(' (functionArg (',' functionArg)*)? ')' window?   # function call
                  | primaryExpression '[' expression ']'                                  # array access
                  | primaryExpression window
                  | primaryExpression '::' dataType                                       # type cast

array             : '[' (expression (',' expression)* ','?)? ']'
structField       : (stringLiteral | identifier) ':' expression
mapEntry          : (INTEGER_VALUE | 'true' | 'false' | 'null' | identifier) ':' expression
functionArg       : 'distinct'? (identifier ('=>' | ':=') expression   # named argument
                                | identifier ':' expression             # named argument of a table function or flow
                                | 'since' ':' 'subscription' stringLiteral   # of changes(...)
                                | identifier '=' expression             # named argument of a table function, flow, or def parameter; otherwise a comparison
                                | expression)

literal           : ('null' | 'true' | 'false' | INTEGER_VALUE | DECIMAL_VALUE | DOUBLE_VALUE
                    | FLOAT_VALUE | EXP_VALUE | stringLiteral) (':' dataType)?       # typed literal, e.g. '2024-01-01':date

whenExpr          : 'when' booleanExpression 'then' expression
elseExpr          : 'else' expression
lambdaExpr        : lambdaParams '->' expression
lambdaParams      : identifier
                  | '(' identifier (',' identifier)* ')'

window            : 'over' '(' ('partition' 'by' expression (',' expression)*)?
                               ('order' 'by' sortItem (',' sortItem)*)?
                               frameSpec? ')'
frameSpec         : 'rows' '[' frameBound? ',' frameBound? ']'
// 0 is the current row, a negative value preceding rows, a positive value following rows.
// An omitted bound is unbounded
frameBound        : '-'? INTEGER_VALUE

dataType          : identifier ('[' dataTypeArg (',' dataTypeArg)* ']')?
dataTypeArg       : INTEGER_VALUE | dataType                   # e.g. decimal[15, 2], array[array[int]]
```
