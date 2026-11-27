package coinboss

import (
	"fmt"
	"net/url"
	"reflect"
	"strconv"
)

// encodeQuery serialises a params struct into url.Values using `url`
// struct tags. Zero-valued fields are omitted — the API treats an absent
// parameter as "use the server default", and every documented parameter
// accepts its default when omitted.
//
// Supported field types: string, bool, all int/uint/float kinds.
func encodeQuery(params any) (url.Values, error) {
	v := url.Values{}
	if params == nil {
		return v, nil
	}
	rv := reflect.ValueOf(params)
	if rv.Kind() == reflect.Pointer {
		if rv.IsNil() {
			return v, nil
		}
		rv = rv.Elem()
	}
	if rv.Kind() != reflect.Struct {
		return nil, fmt.Errorf("coinboss: params must be a struct or *struct, got %T", params)
	}
	rt := rv.Type()
	for i := 0; i < rt.NumField(); i++ {
		f := rt.Field(i)
		if f.PkgPath != "" { // unexported
			continue
		}
		tag := f.Tag.Get("url")
		if tag == "" || tag == "-" {
			continue
		}
		fv := rv.Field(i)
		if fv.IsZero() {
			continue
		}
		var s string
		switch fv.Kind() {
		case reflect.String:
			s = fv.String()
		case reflect.Bool:
			s = strconv.FormatBool(fv.Bool())
		case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
			s = strconv.FormatInt(fv.Int(), 10)
		case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
			s = strconv.FormatUint(fv.Uint(), 10)
		case reflect.Float32, reflect.Float64:
			s = strconv.FormatFloat(fv.Float(), 'f', -1, 64)
		default:
			return nil, fmt.Errorf("coinboss: unsupported param field %s (%s)", f.Name, fv.Kind())
		}
		v.Set(tag, s)
	}
	return v, nil
}
