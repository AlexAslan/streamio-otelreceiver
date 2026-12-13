package logmap

import (
	"github.com/AlexAslan/streamio/record"
)

// ColumnConsumer rebuilds each row of a column batch as a record and delivers them together. Map
// columns are not rebuilt: they are handed on as columns, and their entries go straight into the
// log records.
type ColumnConsumer struct {
	d       *Delivery
	dicts   map[int]dictStrings
	recs    []record.Record
	strs    [][]string
	maps    []mapColumn
	scratch record.Record
}

// mapColumn is a map column of the batch, with the text of its keys and values ready as Go strings.
type mapColumn struct {
	col          *record.Column
	keys, values texts
}

// texts is the Go strings of a string column: one per dictionary entry if it has a dictionary, else
// the whole batch's bytes as a single string that each row's text is cut from.
type texts struct {
	plain string
	dict  []string
}

// at returns row e of col as a Go string.
func (t texts) at(col *record.Column, e int) string {
	if t.dict != nil {
		return t.dict[col.Indexes[e]]
	}
	return t.plain[col.Offsets[e]:col.Offsets[e+1]]
}

// dictStrings is the Go string for every entry of one dictionary.
type dictStrings struct {
	strs []string
	id   uint64
}

// Which of a column's dictionaries a cached set of strings is for.
const (
	dictOfColumn = iota
	dictOfKeys
	dictOfValues
	dictKinds
)

// ConsumeBatch delivers the rows of batch as one batch of logs.
func (c *ColumnConsumer) ConsumeBatch(batch record.Batch) error {
	if cap(c.recs) < batch.Rows {
		c.recs = make([]record.Record, batch.Rows)
		c.strs = make([][]string, batch.Rows)
	}
	c.recs, c.strs = c.recs[:batch.Rows], c.strs[:batch.Rows]
	for i := range c.recs {
		c.recs[i], c.strs[i] = c.recs[i][:0], c.strs[i][:0]
	}
	c.maps = c.maps[:0]

	for ci := range batch.Columns {
		col := &batch.Columns[ci]
		switch {
		case col.Nested():
			c.appendNested(col)
		case col.Kind == record.KindMap && !c.d.mapper.HasRole(col.Name):
			c.maps = append(c.maps, mapColumn{
				col: col, keys: c.texts(ci, dictOfKeys, col.Keys), values: c.texts(ci, dictOfValues, col.Values),
			})
		case col.Kind == record.KindMap:
			c.appendMapValues(col)
		default:
			c.appendScalars(ci, col)
		}
	}
	return c.d.deliver(c.recs, c.strs, c.maps)
}

// appendScalars adds a flat column to every row's record.
func (c *ColumnConsumer) appendScalars(ci int, col *record.Column) {
	var text texts
	if col.Kind == record.KindBytes {
		text = c.texts(ci, dictOfColumn, col)
	}
	for i := range c.recs {
		if col.IsNull(i) {
			continue
		}
		c.recs[i] = c.recs[i].Append(col.Name, col.Value(i))
		s := ""
		if col.Kind == record.KindBytes {
			s = text.at(col, i)
		}
		c.strs[i] = append(c.strs[i], s)
	}
}

// appendNested adds a list or a struct to every row's record, as a value built for the row. It fills a role
// or becomes an attribute like any other column.
func (c *ColumnConsumer) appendNested(col *record.Column) {
	for i := range c.recs {
		if col.IsNull(i) {
			continue
		}
		c.recs[i] = c.recs[i].Append(col.Name, col.NestedValue(i))
		c.strs[i] = append(c.strs[i], "")
	}
}

// appendMapValues adds a map that fills a role to every row's record, as a value built for the row.
func (c *ColumnConsumer) appendMapValues(col *record.Column) {
	for i := range c.recs {
		var value record.Value
		value, c.scratch = col.MapValue(i, c.scratch)
		if len(value.Map) == 0 {
			continue
		}
		// The record holds the entries until it is delivered, so they cannot be the shared scratch.
		c.recs[i] = c.recs[i].Append(col.Name, record.Map(append(record.Record(nil), value.Map...)))
		c.strs[i] = append(c.strs[i], "")
	}
}

// texts returns col's strings. A dictionary's are built once for as long as its ID is unchanged; a
// plain column's bytes become one string, so a batch costs one allocation rather than one per value.
func (c *ColumnConsumer) texts(ci, kind int, col *record.Column) texts {
	if !col.Dictionary() {
		return texts{plain: string(col.Data)}
	}
	return texts{dict: c.dictionary(ci, kind, col)}
}

// dictionary returns the strings of col's dictionary.
func (c *ColumnConsumer) dictionary(ci, kind int, col *record.Column) []string {
	slot := ci*dictKinds + kind
	if cached, ok := c.dicts[slot]; ok && cached.id == col.DictID {
		return cached.strs
	}
	n := len(col.DictOffsets) - 1
	strs := make([]string, n)
	for e := range n {
		strs[e] = string(col.DictData[col.DictOffsets[e]:col.DictOffsets[e+1]])
	}
	if c.dicts == nil {
		c.dicts = map[int]dictStrings{}
	}
	c.dicts[slot] = dictStrings{id: col.DictID, strs: strs}
	return strs
}
