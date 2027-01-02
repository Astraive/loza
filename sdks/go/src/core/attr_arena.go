package core

import (
	"strings"
	"sync"
)

const (
	attrArenaInitCap = 32
	attrArenaMaxCap  = 512
)

type attrNode struct {
	key        string
	val        any
	firstChild int32
	lastChild  int32
	nextSib    int32
	isObject   bool
}

type attrArena struct {
	nodes []attrNode
}

var attrArenaPool = sync.Pool{
	New: func() any {
		return &attrArena{
			nodes: make([]attrNode, 0, attrArenaInitCap),
		}
	},
}

func getAttrArena() *attrArena {
	a := attrArenaPool.Get().(*attrArena)
	a.nodes = a.nodes[:0]
	return a
}

func putAttrArena(a *attrArena) {
	if a == nil {
		return
	}
	clear(a.nodes)
	a.nodes = a.nodes[:0]
	if cap(a.nodes) > attrArenaMaxCap {
		return
	}
	attrArenaPool.Put(a)
}

func (a *attrArena) reset() {
	clear(a.nodes)
	a.nodes = a.nodes[:0]
}

func (a *attrArena) initRoot() int32 {
	a.nodes = append(a.nodes, attrNode{
		firstChild: -1,
		lastChild:  -1,
		nextSib:    -1,
		isObject:   true,
	})
	return 0
}

func (a *attrArena) findChild(parent int32, key string) int32 {
	for idx := a.nodes[parent].firstChild; idx >= 0; idx = a.nodes[idx].nextSib {
		if a.nodes[idx].key == key {
			return idx
		}
	}
	return -1
}

func (a *attrArena) addChild(parent int32, key string, val any, isObject bool) int32 {
	idx := int32(len(a.nodes))
	a.nodes = append(a.nodes, attrNode{
		key:        key,
		val:        val,
		firstChild: -1,
		lastChild:  -1,
		nextSib:    -1,
		isObject:   isObject,
	})
	p := &a.nodes[parent]
	if p.lastChild < 0 {
		p.firstChild = idx
		p.lastChild = idx
	} else {
		a.nodes[p.lastChild].nextSib = idx
		p.lastChild = idx
	}
	return idx
}

func (a *attrArena) setLeaf(parent int32, key string, val any, mergeBefore int32) {
	if idx := a.findChild(parent, key); idx >= 0 {
		if idx < mergeBefore {
			if src, ok := val.(map[string]any); ok && src != nil {
				n := &a.nodes[idx]
				if n.isObject {
					a.insertMapIntoObject(idx, src, mergeBefore)
					return
				}
				if dst, ok := n.val.(map[string]any); ok && dst != nil {
					n.val = nil
					n.isObject = true
					n.firstChild = -1
					n.lastChild = -1
					a.insertMapIntoObject(idx, dst, 0)
					a.insertMapIntoObject(idx, src, mergeBefore)
					return
				}
			}
		}
		n := &a.nodes[idx]
		n.val = val
		n.isObject = false
		n.firstChild = -1
		n.lastChild = -1
		return
	}
	a.addChild(parent, key, val, false)
}

func (a *attrArena) ensureObject(parent int32, key string) int32 {
	if idx := a.findChild(parent, key); idx >= 0 {
		n := &a.nodes[idx]
		if n.isObject {
			return idx
		}
		existingMap, isMap := n.val.(map[string]any)
		n.val = nil
		n.isObject = true
		n.firstChild = -1
		n.lastChild = -1
		if isMap && existingMap != nil {
			a.insertMapIntoObject(idx, existingMap, 0)
		}
		return idx
	}
	return a.addChild(parent, key, nil, true)
}

func (a *attrArena) insertMapIntoObject(parent int32, m map[string]any, mergeBefore int32) {
	for k, v := range m {
		if sub, ok := v.(map[string]any); ok && sub != nil {
			if idx := a.findChild(parent, k); idx >= 0 && idx < mergeBefore {
				n := &a.nodes[idx]
				if n.isObject {
					a.insertMapIntoObject(idx, sub, mergeBefore)
					continue
				}
				if dst, ok := n.val.(map[string]any); ok && dst != nil {
					n.val = nil
					n.isObject = true
					n.firstChild = -1
					n.lastChild = -1
					a.insertMapIntoObject(idx, dst, 0)
					a.insertMapIntoObject(idx, sub, mergeBefore)
					continue
				}
			}
			child := a.ensureObject(parent, k)
			// Overwrite non-merged object with sub's contents.
			if child >= mergeBefore {
				n := &a.nodes[child]
				n.firstChild = -1
				n.lastChild = -1
			}
			a.insertMapIntoObject(child, sub, mergeBefore)
			continue
		}
		a.setLeaf(parent, k, v, mergeBefore)
	}
}

func (a *attrArena) setPath(parent int32, path string, val any, mergeBefore int32) {
	if path == "" {
		return
	}
	cur := parent
	for {
		idx := strings.IndexByte(path, '.')
		if idx < 0 {
			a.setLeaf(cur, path, val, mergeBefore)
			return
		}
		part := path[:idx]
		cur = a.ensureObject(cur, part)
		path = path[idx+1:]
	}
}

func (a *attrArena) insertAttrs(parent int32, attrs []Attr, expandDot bool, mergeBefore int32) {
	for i := range attrs {
		attr := attrs[i]
		if attr.Key == "" {
			continue
		}
		if attr.Kind == KindGroup {
			groupStart := int32(len(a.nodes))
			child := a.ensureObject(parent, attr.Key)
			if children, ok := attr.Value.([]Attr); ok && len(children) > 0 {
				a.insertAttrs(child, children, true, groupStart)
			}
			continue
		}
		val := attr.Value
		if attr.Kind == KindError {
			if err, ok := val.(error); ok {
				val = err.Error()
			}
		}
		if expandDot && strings.IndexByte(attr.Key, '.') >= 0 {
			a.setPath(parent, attr.Key, val, mergeBefore)
			continue
		}
		a.setLeaf(parent, attr.Key, val, mergeBefore)
	}
}

func (a *attrArena) nodeIsNonEmptyObject(idx int32) bool {
	if idx < 0 {
		return false
	}
	n := &a.nodes[idx]
	if n.isObject {
		return n.firstChild >= 0
	}
	if m, ok := n.val.(map[string]any); ok {
		return len(m) > 0
	}
	return false
}
