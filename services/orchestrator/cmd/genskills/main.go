package main

import (
	"flag"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

type skill struct {
	Name        string
	Purpose     string
	Endpoint    string
	Input       string
	Output      string
	SideEffects string
}

func main() {
	root := flag.String("root", ".", "Go source root")
	output := flag.String("output", "skills.md", "generated Markdown path")
	flag.Parse()

	skills, err := readSkills(*root)
	if err != nil {
		fatal(err)
	}
	if len(skills) == 0 {
		fatal(fmt.Errorf("no // Skill: comments found under %s", *root))
	}
	markdown := renderSkills(skills)
	if err := os.MkdirAll(filepath.Dir(*output), 0o755); err != nil {
		fatal(err)
	}
	if err := os.WriteFile(*output, []byte(markdown), 0o644); err != nil {
		fatal(err)
	}
}

func readSkills(root string) ([]skill, error) {
	files := make([]string, 0)
	err := filepath.WalkDir(root, func(path string, entry os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			if path != root && (strings.HasPrefix(entry.Name(), ".") || entry.Name() == "vendor") {
				return filepath.SkipDir
			}
			return nil
		}
		if strings.HasSuffix(path, ".go") && !strings.HasSuffix(path, "_test.go") {
			files = append(files, path)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	sort.Strings(files)

	byName := map[string]skill{}
	for _, path := range files {
		parsed, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.ParseComments)
		if err != nil {
			return nil, fmt.Errorf("parse %s: %w", path, err)
		}
		for _, group := range parsed.Comments {
			item := parseSkillComment(group)
			if item.Name == "" {
				continue
			}
			if _, exists := byName[item.Name]; exists {
				return nil, fmt.Errorf("duplicate skill %q", item.Name)
			}
			if item.Purpose == "" || item.Endpoint == "" || item.Input == "" || item.Output == "" || item.SideEffects == "" {
				return nil, fmt.Errorf("skill %q is missing required comment fields", item.Name)
			}
			byName[item.Name] = item
		}
	}

	order := []string{"assess_message", "recognize_flow", "plan_signal_drift", "estimate_labeling_cost", "read_workflow_rules"}
	out := make([]skill, 0, len(byName))
	for _, name := range order {
		if item, ok := byName[name]; ok {
			out = append(out, item)
			delete(byName, name)
		}
	}
	extra := make([]string, 0, len(byName))
	for name := range byName {
		extra = append(extra, name)
	}
	sort.Strings(extra)
	for _, name := range extra {
		out = append(out, byName[name])
	}
	return out, nil
}

func parseSkillComment(group *ast.CommentGroup) skill {
	fields := map[string]string{}
	for _, line := range strings.Split(group.Text(), "\n") {
		key, value, ok := strings.Cut(strings.TrimSpace(line), ":")
		if !ok {
			continue
		}
		fields[strings.TrimSpace(key)] = strings.TrimSpace(value)
	}
	return skill{
		Name:        fields["Skill"],
		Purpose:     fields["Purpose"],
		Endpoint:    fields["Endpoint"],
		Input:       fields["Input"],
		Output:      fields["Output"],
		SideEffects: fields["SideEffects"],
	}
}

func renderSkills(skills []skill) string {
	var out strings.Builder
	out.WriteString("# ClosingThreads Signal Skills\n\n")
	out.WriteString("Generated from structured Go comments. These operations assess and route evidence; workflow recommendations never execute automatically.\n\n")
	for _, item := range skills {
		fmt.Fprintf(&out, "## `%s`\n\n", item.Name)
		fmt.Fprintf(&out, "%s\n\n", item.Purpose)
		fmt.Fprintf(&out, "- **Endpoint:** `%s`\n", item.Endpoint)
		fmt.Fprintf(&out, "- **Input:** %s\n", item.Input)
		fmt.Fprintf(&out, "- **Output:** %s\n", item.Output)
		fmt.Fprintf(&out, "- **Side effects:** %s\n\n", item.SideEffects)
	}
	return strings.TrimRight(out.String(), "\n") + "\n"
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, err)
	os.Exit(1)
}
