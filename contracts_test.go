package coinboss

import (
	"context"
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"net/http"
	"net/url"
	"os"
	"reflect"
	"strings"
	"testing"
)

type contractParameter struct {
	Name     string
	In       string
	Required bool
}

type contractMethod struct {
	service string
	name    string
}

// TestRESTEndpointContracts checks the generated client against the checked-in
// OpenAPI snapshot. The fixture supplies the routes and parameter names; the
// generated doc links only identify which SDK method implements each operation.
func TestRESTEndpointContracts(t *testing.T) {
	var spec struct {
		Paths map[string]struct {
			Get struct {
				OperationID string
				Parameters  []contractParameter
			}
		}
	}
	readJSONFixture(t, ".meta/openapi.json", &spec)
	methods := restContractMethods(t)
	if len(spec.Paths) == 0 || len(methods) != len(spec.Paths) {
		t.Fatalf("OpenAPI has %d routes, SDK documents %d methods", len(spec.Paths), len(methods))
	}

	for route, path := range spec.Paths {
		operation := path.Get
		ref, ok := methods[operation.OperationID]
		if !ok {
			t.Errorf("GET %s: SDK method for %q missing", route, operation.OperationID)
			continue
		}
		t.Run(operation.OperationID, func(t *testing.T) {
			calls := 0
			var wantURI string
			c := NewClient(WithRateLimit(0, 0), WithHTTPClient(&http.Client{
				Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
					calls++
					if req.Method != http.MethodGet || req.URL.RequestURI() != wantURI {
						t.Errorf("got %s %s, want GET %s", req.Method, req.URL.RequestURI(), wantURI)
					}
					if calls == 1 {
						return stubResponse(http.StatusOK, `{"success":true}`), nil
					}
					return stubResponse(http.StatusNotFound, `{"success":false,"code":"NOT_FOUND"}`), nil
				}),
			}))
			defer func() { _ = c.Close() }()

			method := reflect.ValueOf(c).Elem().FieldByName(ref.service).MethodByName(ref.name)
			if !method.IsValid() {
				t.Fatalf("SDK method %s.%s missing", ref.service, ref.name)
			}
			args, uri, requiredStrings := contractRequest(t, method.Type(), route, operation.Parameters)
			wantURI = uri

			result := method.Call(args)
			if result[0].IsNil() || !result[1].IsNil() || calls != 1 {
				t.Fatalf("successful request returned %v, error %v, HTTP calls %d", result[0], result[1], calls)
			}
			result = method.Call(args)
			err, _ := result[1].Interface().(error)
			if !result[0].IsNil() || !AsAPIError(err).IsNotFound() || calls != 2 {
				t.Fatalf("failed request returned %v, error %v, HTTP calls %d", result[0], result[1], calls)
			}

			for index, name := range requiredStrings {
				invalid := append([]reflect.Value(nil), args...)
				invalid[index] = reflect.Zero(args[index].Type())
				result := method.Call(invalid)
				var paramErr *errParam
				err, _ := result[1].Interface().(error)
				if !result[0].IsNil() || !errors.As(err, &paramErr) || paramErr.name != name || calls != 2 {
					t.Errorf("empty required %q returned %v, error %v, HTTP calls %d", name, result[0], err, calls)
				}
			}
		})
	}
}

func restContractMethods(t *testing.T) map[string]contractMethod {
	t.Helper()
	client := reflect.TypeOf(Client{})
	services := make(map[string]string)
	for _, field := range reflect.VisibleFields(client) {
		if field.IsExported() && field.Type.Kind() == reflect.Pointer {
			services[field.Type.Elem().Name()] = field.Name
		}
	}

	files, err := os.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	const docPrefix = "// Docs: https://www.coinboss.com/api-docs/reference/"
	methods := make(map[string]contractMethod)
	fset := token.NewFileSet()
	for _, entry := range files {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(fset, name, nil, parser.ParseComments|parser.SkipObjectResolution)
		if err != nil {
			t.Fatal(err)
		}
		for _, decl := range file.Decls {
			method, ok := decl.(*ast.FuncDecl)
			if !ok || method.Recv == nil || method.Doc == nil {
				continue
			}
			for _, doc := range method.Doc.List {
				id, ok := strings.CutPrefix(doc.Text, docPrefix)
				if !ok {
					continue
				}
				receiver := method.Recv.List[0].Type
				if ptr, ok := receiver.(*ast.StarExpr); ok {
					receiver = ptr.X
				}
				serviceType, ok := receiver.(*ast.Ident)
				if !ok || services[serviceType.Name] == "" {
					t.Fatalf("%s: unknown service for OpenAPI operation %q", name, id)
				}
				if _, exists := methods[id]; exists {
					t.Fatalf("duplicate SDK method for OpenAPI operation %q", id)
				}
				methods[id] = contractMethod{service: services[serviceType.Name], name: method.Name.Name}
			}
		}
	}
	return methods
}

func contractRequest(t *testing.T, method reflect.Type, route string, parameters []contractParameter) ([]reflect.Value, string, map[int]string) {
	t.Helper()
	args := []reflect.Value{reflect.ValueOf(context.Background())}
	query := url.Values{}
	requiredStrings := make(map[int]string)
	var optional []contractParameter

	// Public methods take path arguments first and then required query
	// arguments. Optional query arguments are fields of the final struct.
	for _, in := range []string{"path", "query"} {
		for _, param := range parameters {
			if param.In != in {
				continue
			}
			if in == "query" && !param.Required {
				optional = append(optional, param)
				continue
			}
			pos := len(args)
			if pos >= method.NumIn() {
				t.Fatalf("missing SDK argument for %s %q", in, param.Name)
			}
			value := reflect.New(method.In(pos)).Elem()
			text := setContractValue(t, value, param.Name)
			if value.Kind() == reflect.String {
				requiredStrings[pos] = param.Name
			}
			args = append(args, value)
			if in == "path" {
				route = strings.ReplaceAll(route, "{"+param.Name+"}", url.PathEscape(text))
			} else {
				query.Set(param.Name, text)
			}
		}
	}
	if len(optional) > 0 {
		if len(args) >= method.NumIn() || method.In(len(args)).Kind() != reflect.Pointer ||
			method.In(len(args)).Elem().Kind() != reflect.Struct {
			t.Fatal("missing SDK options struct")
		}
		options := reflect.New(method.In(len(args)).Elem())
		fields := make(map[string]reflect.Value)
		for i := 0; i < options.Elem().NumField(); i++ {
			tag := options.Elem().Type().Field(i).Tag.Get("url")
			fields[tag] = options.Elem().Field(i)
		}
		for _, param := range optional {
			field, ok := fields[param.Name]
			if !ok {
				t.Fatalf("missing SDK option for %q", param.Name)
			}
			query.Set(param.Name, setContractValue(t, field, param.Name))
		}
		args = append(args, options)
	}
	if len(args) != method.NumIn() {
		t.Fatalf("SDK expects %d arguments, OpenAPI supplies %d", method.NumIn(), len(args))
	}
	if len(query) != 0 {
		route += "?" + query.Encode()
	}
	return args, route, requiredStrings
}

func setContractValue(t *testing.T, value reflect.Value, name string) string {
	t.Helper()
	switch value.Kind() {
	case reflect.String:
		s := name + "/a +&="
		value.SetString(s)
		return s
	case reflect.Int64:
		value.SetInt(5)
		return "5"
	case reflect.Float64:
		value.SetFloat(1.25)
		return "1.25"
	case reflect.Bool:
		value.SetBool(true)
		return "true"
	default:
		t.Fatalf("unsupported SDK parameter %q of type %s", name, value.Type())
		return ""
	}
}
