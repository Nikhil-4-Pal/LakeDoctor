"""Conservative SQL-to-range extraction; never executes SQL."""
import re
from datetime import date
from sqlglot import exp, parse
from sqlglot.errors import SqlglotError
from .predicate_ranges import Interval, constraint

_NAME = re.compile(r'[A-Za-z_][A-Za-z0-9_]*\Z')
_INT = re.compile(r'[0-9]+\Z')
_OPS = {exp.EQ:'eq', exp.GT:'gt', exp.GTE:'gte', exp.LT:'lt', exp.LTE:'lte'}
_REVERSE = {'eq':'eq','gt':'lt','gte':'lte','lt':'gt','lte':'gte'}

class Unsupported(ValueError):
    pass


def _unwrap(node):
    while isinstance(node, exp.Paren):
        node = node.this
    return node


def _identifier(node):
    if not isinstance(node, exp.Identifier) or not _NAME.fullmatch(node.name):
        raise Unsupported('unsupported_identifier')
    return node.name


def _literal(node, kind):
    node = _unwrap(node)
    if kind == 'integer':
        sign = -1 if isinstance(node, exp.Neg) else 1
        if sign == -1: node = node.this
        if not isinstance(node, exp.Literal) or node.is_string or not _INT.fullmatch(str(node.this)):
            raise Unsupported('expected_integer_literal')
        val = sign * int(node.this)
        if not -(2**63) <= val < 2**63:
            raise Unsupported('integer_out_of_range')
        return val
    if (type(node) is exp.Cast and isinstance(node.args.get('to'), exp.DataType)
            and node.args['to'].this == exp.DataType.Type.DATE
            and isinstance(node.this, exp.Literal) and node.this.is_string):
        try:
            raw = node.this.this
            d = date.fromisoformat(raw)
            if d.isoformat() != raw: raise ValueError()
            return d.toordinal()
        except ValueError:
            raise Unsupported('invalid_iso_date') from None
    raise Unsupported('expected_typed_date_literal')


def _column(node, columns, qualifier):
    if not isinstance(node, exp.Column) or node.args.get('catalog') or node.args.get('db'):
        raise Unsupported('expected_simple_column')
    name = _identifier(node.this)
    if node.args.get('table') is not None and _identifier(node.args['table']) != qualifier:
        raise Unsupported('unknown_column_qualifier')
    if name not in columns:
        raise Unsupported('undeclared_predicate_column')
    return name


def _merge(node, columns, qualifier, result):
    node = _unwrap(node)
    if isinstance(node, exp.And):
        _merge(node.this, columns, qualifier, result)
        _merge(node.expression, columns, qualifier, result)
        return
    if isinstance(node, exp.Between):
        if any(v for k,v in node.args.items() if k not in {'this','low','high'}):
            raise Unsupported('unsupported_between_modifier')
        name = _column(_unwrap(node.this), columns, qualifier)
        interval = Interval(_literal(node.args['low'], columns[name]), _literal(node.args['high'], columns[name]))
    elif type(node) in _OPS:
        left, right = _unwrap(node.this), _unwrap(node.expression)
        op = _OPS[type(node)]
        if isinstance(right, exp.Column) and not isinstance(left, exp.Column):
            left, right, op = right, left, _REVERSE[op]
        name = _column(left, columns, qualifier)
        interval = constraint(op, _literal(right, columns[name]))
    else:
        raise Unsupported('unsupported_predicate')
    if columns[name] == 'date':
        interval = interval.intersect(Interval(date.min.toordinal(), date.max.toordinal()))
    else:
        interval = interval.intersect(Interval(-(2**63), 2**63-1))
    result[name] = result.get(name, Interval()).intersect(interval)


def analyze_sql(sql, *, table, columns):
    """Return range predicates for one declared physical table; no SQL execution.

    Column types describe a caller-verified schema (signed 64-bit integers or DATE).
    Unfiltered means no WHERE, not evidence of a physical full scan.
    """
    parts = table.split('.')
    if len(parts) != 3 or not all(_NAME.fullmatch(x) for x in parts):
        raise ValueError('table must be a simple catalog.namespace.table identifier')
    if not columns or any(not _NAME.fullmatch(k) or v not in {'integer','date'} for k,v in columns.items()):
        raise ValueError('invalid declared columns')
    def response(status, reason=None, constraints=None):
        return {'status':status,'reason':reason,'table':table if status != 'unsupported' else None,
                'constraints':constraints or {}}
    if not isinstance(sql, str) or not sql.strip() or len(sql) > 100000:
        return response('unsupported','invalid_sql_input')
    try:
        trees = parse(sql, read='spark')
        if len(trees) != 1 or not isinstance(trees[0], exp.Select):
            raise Unsupported('expected_single_select')
        tree = trees[0]
        allowed = {'expressions','from','from_','where','distinct','group','order'}
        if any(v for k,v in tree.args.items() if k not in allowed):
            raise Unsupported('unsupported_select_clause')
        if len(list(tree.find_all(exp.Select))) != 1 or len(list(tree.find_all(exp.Table))) != 1:
            raise Unsupported('expected_single_table')
        from_ = tree.args.get('from_') or tree.args.get('from')
        t = from_.this if from_ else None
        if not isinstance(t, exp.Table) or any(v for k,v in t.args.items() if k not in {'this','db','catalog','alias'}):
            raise Unsupported('unsupported_table_reference')
        if any(v for k,v in from_.args.items() if k != 'this'):
            raise Unsupported('unsupported_from_clause')
        actual = [_identifier(t.args.get(k)) for k in ('catalog','db','this')]
        if actual != parts:
            raise Unsupported('table_mismatch')
        alias = t.args.get('alias')
        if alias is not None and alias.args.get('columns'):
            raise Unsupported('column_alias_list')
        qualifier = _identifier(alias.this) if alias is not None else parts[-1]
        where = tree.args.get('where')
        if where is None: return response('unfiltered')
        result = {}
        _merge(where.this, columns, qualifier, result)
        status = 'empty' if any(x.empty for x in result.values()) else 'supported'
        return response(status, constraints={k:result[k].as_dict(columns[k]) for k in sorted(result)})
    except Unsupported as e:
        return response('unsupported', str(e))
    except (SqlglotError, RecursionError):
        return response('unsupported','parse_error')
