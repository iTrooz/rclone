package vfs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"runtime"
	"slices"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"
	"unsafe"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/filter"
	"github.com/rclone/rclone/fs/object"
	"github.com/rclone/rclone/fs/operations"
	"github.com/rclone/rclone/fstest"
	"github.com/rclone/rclone/vfs/vfscommon"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func dirCreate(t *testing.T) (r *fstest.Run, vfs *VFS, dir *Dir, item fstest.Item) {
	r, vfs = newTestVFS(t)

	file1 := r.WriteObject(context.Background(), "dir/file1", "file1 contents", t1)
	r.CheckRemoteItems(t, file1)

	node, err := vfs.Stat("dir")
	require.NoError(t, err)
	require.True(t, node.IsDir())

	return r, vfs, node.(*Dir), file1
}

// TestDirLinksInvalidName checks that with --links an object called
// "...rclonelink" doesn't become a directory entry called "..", which
// would address the parent, whether it comes from a listing or from
// the cache.
func TestDirLinksInvalidName(t *testing.T) {
	opt := vfscommon.Opt
	opt.Links = true
	r, vfs := newTestVFSOpt(t, &opt)

	file1 := r.WriteObject(context.Background(), "dir/.."+fs.LinkSuffix, "target", t1)
	file2 := r.WriteObject(context.Background(), "dir/file1", "file1 contents", t1)
	r.CheckRemoteItems(t, file1, file2)

	node, err := vfs.Stat("dir")
	require.NoError(t, err)
	dir := node.(*Dir)

	checkEntries := func() {
		t.Helper()
		entries, err := dir.ReadDirAll()
		require.NoError(t, err)
		var names []string
		for _, entry := range entries {
			names = append(names, entry.Name())
		}
		assert.Equal(t, []string{"file1"}, names)
	}
	checkEntries()

	for _, leaf := range []string{".." + fs.LinkSuffix, "." + fs.LinkSuffix, fs.LinkSuffix} {
		dir.AddVirtual(leaf, 6, false)
	}
	checkEntries()
}

func TestDirMethods(t *testing.T) {
	_, vfs, dir, _ := dirCreate(t)

	// String
	assert.Equal(t, "dir/", dir.String())
	assert.Equal(t, "<nil *Dir>", (*Dir)(nil).String())

	// IsDir
	assert.Equal(t, true, dir.IsDir())

	// IsFile
	assert.Equal(t, false, dir.IsFile())

	// Mode
	assert.Equal(t, os.FileMode(vfs.Opt.DirPerms), dir.Mode())

	// Name
	assert.Equal(t, "dir", dir.Name())

	// Path
	assert.Equal(t, "dir", dir.Path())

	// Sys
	assert.Equal(t, nil, dir.Sys())

	// SetSys
	dir.SetSys(42)
	assert.Equal(t, 42, dir.Sys())

	// Inode
	assert.NotEqual(t, uint64(0), dir.Inode())

	// Node
	assert.Equal(t, dir, dir.Node())

	// ModTime
	assert.WithinDuration(t, t1, dir.ModTime(), 100*365*24*60*60*time.Second)

	// Size
	assert.Equal(t, int64(0), dir.Size())

	// Sync
	assert.NoError(t, dir.Sync())

	// DirEntry
	assert.Equal(t, dir.entry, dir.DirEntry())

	// VFS
	assert.Equal(t, vfs, dir.VFS())
}

func TestDirForgetAll(t *testing.T) {
	_, vfs, dir, file1 := dirCreate(t)

	// Make sure / and dir are in cache
	_, err := vfs.Stat(file1.Path)
	require.NoError(t, err)

	root, err := vfs.Root()
	require.NoError(t, err)

	assert.Equal(t, 1, len(root.items))
	assert.Equal(t, 1, len(dir.items))
	assert.False(t, root.read.IsZero())
	assert.False(t, dir.read.IsZero())

	dir.ForgetAll()
	assert.Equal(t, 1, len(root.items))
	assert.Equal(t, 0, len(dir.items))
	assert.False(t, root.read.IsZero())
	assert.True(t, dir.read.IsZero())

	root.ForgetAll()
	assert.Equal(t, 0, len(root.items))
	assert.Equal(t, 0, len(dir.items))
	assert.True(t, root.read.IsZero())
}

func TestDirForgetPath(t *testing.T) {
	_, vfs, dir, file1 := dirCreate(t)

	// Make sure / and dir are in cache
	_, err := vfs.Stat(file1.Path)
	require.NoError(t, err)

	root, err := vfs.Root()
	require.NoError(t, err)

	assert.Equal(t, 1, len(root.items))
	assert.Equal(t, 1, len(dir.items))
	assert.False(t, root.read.IsZero())
	assert.False(t, dir.read.IsZero())

	root.ForgetPath("dir/notfound", fs.EntryObject)
	assert.Equal(t, 1, len(root.items))
	assert.Equal(t, 1, len(dir.items))
	assert.False(t, root.read.IsZero())
	assert.True(t, dir.read.IsZero())

	root.ForgetPath("dir", fs.EntryDirectory)
	assert.Equal(t, 1, len(root.items))
	assert.Equal(t, 0, len(dir.items))
	assert.True(t, root.read.IsZero())

	root.ForgetPath("not/in/cache", fs.EntryDirectory)
	assert.Equal(t, 1, len(root.items))
	assert.Equal(t, 0, len(dir.items))
}

func TestDirWalk(t *testing.T) {
	r, vfs, _, file1 := dirCreate(t)

	file2 := r.WriteObject(context.Background(), "fil/a/b/c", "super long file", t1)
	r.CheckRemoteItems(t, file1, file2)

	root, err := vfs.Root()
	require.NoError(t, err)

	// Forget the cache since we put another object in
	root.ForgetAll()

	// Read the directories in
	_, err = vfs.Stat("dir")
	require.NoError(t, err)
	_, err = vfs.Stat("fil/a/b")
	require.NoError(t, err)
	fil, err := vfs.Stat("fil")
	require.NoError(t, err)

	var result []string
	fn := func(d *Dir) {
		result = append(result, d.path)
	}

	result = nil
	root.walk(fn)
	sort.Strings(result) // sort as there is a map traversal involved
	assert.Equal(t, []string{"", "dir", "fil", "fil/a", "fil/a/b"}, result)

	assert.Nil(t, root.cachedDir("not found"))
	if dir := root.cachedDir("dir"); assert.NotNil(t, dir) {
		result = nil
		dir.walk(fn)
		assert.Equal(t, []string{"dir"}, result)
	}
	if dir := root.cachedDir("fil"); assert.NotNil(t, dir) {
		result = nil
		dir.walk(fn)
		assert.Equal(t, []string{"fil/a/b", "fil/a", "fil"}, result)
	}
	if dir := fil.(*Dir); assert.NotNil(t, dir) {
		result = nil
		dir.walk(fn)
		assert.Equal(t, []string{"fil/a/b", "fil/a", "fil"}, result)
	}
	if dir := root.cachedDir("fil/a"); assert.NotNil(t, dir) {
		result = nil
		dir.walk(fn)
		assert.Equal(t, []string{"fil/a/b", "fil/a"}, result)
	}
	if dir := fil.(*Dir).cachedDir("a"); assert.NotNil(t, dir) {
		result = nil
		dir.walk(fn)
		assert.Equal(t, []string{"fil/a/b", "fil/a"}, result)
	}
	if dir := root.cachedDir("fil/a"); assert.NotNil(t, dir) {
		result = nil
		dir.walk(fn)
		assert.Equal(t, []string{"fil/a/b", "fil/a"}, result)
	}
	if dir := root.cachedDir("fil/a/b"); assert.NotNil(t, dir) {
		result = nil
		dir.walk(fn)
		assert.Equal(t, []string{"fil/a/b"}, result)
	}
}

func TestDirSetModTime(t *testing.T) {
	_, vfs, dir, _ := dirCreate(t)

	err := dir.SetModTime(t1)
	require.NoError(t, err)
	assert.WithinDuration(t, t1, dir.ModTime(), time.Second)

	err = dir.SetModTime(t2)
	require.NoError(t, err)
	assert.WithinDuration(t, t2, dir.ModTime(), time.Second)

	vfs.Opt.ReadOnly = true
	err = dir.SetModTime(t2)
	assert.Equal(t, EROFS, err)
}

func TestDirStat(t *testing.T) {
	_, _, dir, _ := dirCreate(t)

	node, err := dir.Stat("file1")
	require.NoError(t, err)
	_, ok := node.(*File)
	assert.True(t, ok)
	assert.Equal(t, int64(14), node.Size())
	assert.Equal(t, "file1", node.Name())

	_, err = dir.Stat("not found")
	assert.Equal(t, ENOENT, err)
}

// This lists dir and checks the listing is as expected
func checkListing(t *testing.T, dir *Dir, want []string) {
	var got []string
	nodes, err := dir.ReadDirAll()
	require.NoError(t, err)
	for _, node := range nodes {
		got = append(got, fmt.Sprintf("%s,%d,%v", node.Name(), node.Size(), node.IsDir()))
	}
	assert.Equal(t, want, got)
}

func TestDirReadDirAll(t *testing.T) {
	r, vfs := newTestVFS(t)

	file1 := r.WriteObject(context.Background(), "dir/file1", "file1 contents", t1)
	file2 := r.WriteObject(context.Background(), "dir/file2", "file2- contents", t2)
	file3 := r.WriteObject(context.Background(), "dir/subdir/file3", "file3-- contents", t3)
	r.CheckRemoteItems(t, file1, file2, file3)

	node, err := vfs.Stat("dir")
	require.NoError(t, err)
	dir := node.(*Dir)

	checkListing(t, dir, []string{"file1,14,false", "file2,15,false", "subdir,0,true"})

	node, err = vfs.Stat("")
	require.NoError(t, err)
	root := node.(*Dir)

	checkListing(t, root, []string{"dir,0,true"})

	node, err = vfs.Stat("dir/subdir")
	require.NoError(t, err)
	subdir := node.(*Dir)

	checkListing(t, subdir, []string{"file3,16,false"})

	t.Run("Virtual", func(t *testing.T) {
		// Add some virtual entries and check what happens
		dir.AddVirtual("virtualFile", 17, false)
		dir.AddVirtual("virtualDir", 0, true)
		// Remove some existing entries
		dir.DelVirtual("file2")
		dir.DelVirtual("subdir")

		checkListing(t, dir, []string{"file1,14,false", "virtualDir,0,true", "virtualFile,17,false"})

		// Now action the deletes and uploads
		_ = r.WriteObject(context.Background(), "dir/virtualFile", "virtualFile contents", t1)
		_ = r.WriteObject(context.Background(), "dir/virtualDir/testFile", "testFile contents", t1)
		o, err := r.Fremote.NewObject(context.Background(), "dir/file2")
		require.NoError(t, err)
		require.NoError(t, o.Remove(context.Background()))
		require.NoError(t, operations.Purge(context.Background(), r.Fremote, "dir/subdir"))

		// Force a directory reload...
		dir.invalidateDir("dir")

		checkListing(t, dir, []string{"file1,14,false", "virtualDir,0,true", "virtualFile,20,false"})

		// check no virtuals left
		dir.mu.Lock()
		assert.Nil(t, dir.virtual)
		dir.mu.Unlock()

		// Add some virtual entries and check what happens
		dir.AddVirtual("virtualFile2", 100, false)
		dir.AddVirtual("virtualDir2", 0, true)
		// Remove some existing entries
		dir.DelVirtual("file1")

		checkListing(t, dir, []string{"virtualDir,0,true", "virtualDir2,0,true", "virtualFile,20,false", "virtualFile2,100,false"})

		// Force a directory reload...
		dir.invalidateDir("dir")

		want := []string{"file1,14,false", "virtualDir,0,true", "virtualDir2,0,true", "virtualFile,20,false", "virtualFile2,100,false"}
		features := r.Fremote.Features()
		if features.CanHaveEmptyDirectories {
			// snip out virtualDir2 which will only be present if can't have empty dirs
			want = slices.Delete(want, 2, 3)
		}
		checkListing(t, dir, want)

		// Check that forgetting the root doesn't invalidate the virtual entries
		root.ForgetAll()

		checkListing(t, dir, want)
	})
}

func TestDirOpen(t *testing.T) {
	_, _, dir, _ := dirCreate(t)

	fd, err := dir.Open(os.O_RDONLY)
	require.NoError(t, err)
	_, ok := fd.(*DirHandle)
	assert.True(t, ok)
	require.NoError(t, fd.Close())

	_, err = dir.Open(os.O_WRONLY)
	assert.Equal(t, EPERM, err)
}

func TestDirCreate(t *testing.T) {
	_, vfs, dir, _ := dirCreate(t)

	origModTime := dir.ModTime()
	time.Sleep(100 * time.Millisecond) // for low rez Windows timers
	file, err := dir.Create("potato", os.O_WRONLY|os.O_CREATE)
	require.NoError(t, err)
	assert.Equal(t, int64(0), file.Size())
	assert.True(t, dir.ModTime().After(origModTime))

	fd, err := file.Open(os.O_WRONLY | os.O_CREATE)
	require.NoError(t, err)

	// FIXME Note that this fails with the current implementation
	// until the file has been opened.

	// file2, err := vfs.Stat("dir/potato")
	// require.NoError(t, err)
	// assert.Equal(t, file, file2)

	n, err := fd.Write([]byte("hello"))
	require.NoError(t, err)
	assert.Equal(t, 5, n)

	require.NoError(t, fd.Close())

	file2, err := vfs.Stat("dir/potato")
	require.NoError(t, err)
	assert.Equal(t, int64(5), file2.Size())

	// Try creating the file again - make sure we get the same file node
	file3, err := dir.Create("potato", os.O_RDWR|os.O_CREATE)
	require.NoError(t, err)
	assert.Equal(t, int64(5), file3.Size())
	assert.Equal(t, fmt.Sprintf("%p", file), fmt.Sprintf("%p", file3), "didn't return same node")

	// Test read only fs creating new
	vfs.Opt.ReadOnly = true
	_, err = dir.Create("sausage", os.O_WRONLY|os.O_CREATE)
	assert.Equal(t, EROFS, err)
}

func TestDirMkdir(t *testing.T) {
	r, vfs, dir, file1 := dirCreate(t)

	_, err := dir.Mkdir("file1")
	assert.Error(t, err)

	origModTime := dir.ModTime()
	time.Sleep(100 * time.Millisecond) // for low rez Windows timers
	sub, err := dir.Mkdir("sub")
	assert.NoError(t, err)
	assert.True(t, dir.ModTime().After(origModTime))

	// check the vfs
	checkListing(t, dir, []string{"file1,14,false", "sub,0,true"})
	checkListing(t, sub, []string(nil))

	// check the underlying r.Fremote
	fstest.CheckListingWithPrecision(t, r.Fremote, []fstest.Item{file1}, []string{"dir", "dir/sub"}, r.Fremote.Precision())

	vfs.Opt.ReadOnly = true
	_, err = dir.Mkdir("sausage")
	assert.Equal(t, EROFS, err)
}

func TestDirMkdirSub(t *testing.T) {
	r, vfs, dir, file1 := dirCreate(t)

	_, err := dir.Mkdir("file1")
	assert.Error(t, err)

	sub, err := dir.Mkdir("sub")
	assert.NoError(t, err)

	subsub, err := sub.Mkdir("subsub")
	assert.NoError(t, err)

	// check the vfs
	checkListing(t, dir, []string{"file1,14,false", "sub,0,true"})
	checkListing(t, sub, []string{"subsub,0,true"})
	checkListing(t, subsub, []string(nil))

	// check the underlying r.Fremote
	fstest.CheckListingWithPrecision(t, r.Fremote, []fstest.Item{file1}, []string{"dir", "dir/sub", "dir/sub/subsub"}, r.Fremote.Precision())

	vfs.Opt.ReadOnly = true
	_, err = dir.Mkdir("sausage")
	assert.Equal(t, EROFS, err)
}

// TestDirUnsafeName checks that a name which isn't a single safe path
// element is refused by everything which creates a node, so it can't
// build a path outside the directory. At the root path.Join("", "..")
// preserves the "..", so this would otherwise make a node whose path is
// outside the VFS root.
func TestDirUnsafeName(t *testing.T) {
	r, vfs, dir, file1 := dirCreate(t)

	root, err := vfs.Root()
	require.NoError(t, err)

	for _, d := range []*Dir{root, dir} {
		for _, name := range []string{"", ".", "..", "sub/dir", "../escape", "escape/.."} {
			t.Run(fmt.Sprintf("%q in %q", name, d.Path()), func(t *testing.T) {
				_, err := d.Mkdir(name)
				assert.Equal(t, EINVAL, err, "Mkdir")

				_, err = d.Create(name, os.O_WRONLY|os.O_CREATE)
				assert.Equal(t, EINVAL, err, "Create")

				err = dir.Rename("file1", name, d)
				assert.Equal(t, EINVAL, err, "Rename")

				// The source name is only looked up so isn't found
				err = d.Rename(name, "renamed", dir)
				assert.Equal(t, ENOENT, err, "Rename source")
			})
		}
	}

	// such a name can't be looked up either
	_, err = vfs.Stat("..")
	assert.Equal(t, ENOENT, err)
	_, err = vfs.Stat("../escape")
	assert.Equal(t, ENOENT, err)

	// check nothing was made in the vfs or the underlying r.Fremote
	checkListing(t, root, []string{"dir,0,true"})
	checkListing(t, dir, []string{"file1,14,false"})
	r.CheckRemoteItems(t, file1)
}

func TestDirRemove(t *testing.T) {
	r, vfs, dir, _ := dirCreate(t)

	// check directory is there
	node, err := vfs.Stat("dir")
	require.NoError(t, err)
	assert.True(t, node.IsDir())

	err = dir.Remove()
	assert.Equal(t, ENOTEMPTY, err)

	// Delete the sub file
	node, err = vfs.Stat("dir/file1")
	require.NoError(t, err)
	err = node.Remove()
	require.NoError(t, err)

	// Remove the now empty directory
	err = dir.Remove()
	require.NoError(t, err)

	// check directory is not there
	_, err = vfs.Stat("dir")
	assert.Equal(t, ENOENT, err)

	// check the vfs
	root, err := vfs.Root()
	require.NoError(t, err)
	checkListing(t, root, []string(nil))

	// check the underlying r.Fremote
	fstest.CheckListingWithPrecision(t, r.Fremote, []fstest.Item{}, []string{}, r.Fremote.Precision())

	// read only check
	vfs.Opt.ReadOnly = true
	err = dir.Remove()
	assert.Equal(t, EROFS, err)
}

// Removing a directory leaves no virtual entries counted in its parent, so the
// parent can still forget its cache.
func TestDirRemoveVirtuals(t *testing.T) {
	_, vfs, dir, _ := dirCreate(t)
	root, err := vfs.Root()
	require.NoError(t, err)

	// Remove the directory's contents and then the directory, before a
	// listing has confirmed the contents are gone.
	require.NoError(t, dir.RemoveName("file1"))
	require.NoError(t, root.RemoveName("dir"))

	assert.False(t, root.ForgetAll(), "root holds virtual entries after rmdir")

	dir.ForgetAll()
	assert.False(t, root.ForgetAll(), "root holds virtual entries after the removed dir is forgotten")
}

func TestDirRemoveAll(t *testing.T) {
	r, vfs, dir, _ := dirCreate(t)

	// Remove the directory and contents
	err := dir.RemoveAll()
	require.NoError(t, err)

	// check the vfs
	root, err := vfs.Root()
	require.NoError(t, err)
	checkListing(t, root, []string(nil))

	// check the underlying r.Fremote
	fstest.CheckListingWithPrecision(t, r.Fremote, []fstest.Item{}, []string{}, r.Fremote.Precision())

	// read only check
	vfs.Opt.ReadOnly = true
	err = dir.RemoveAll()
	assert.Equal(t, EROFS, err)
}

func TestDirRemoveName(t *testing.T) {
	r, vfs, dir, _ := dirCreate(t)

	origModTime := dir.ModTime()
	time.Sleep(100 * time.Millisecond) // for low rez Windows timers
	err := dir.RemoveName("file1")
	require.NoError(t, err)
	assert.True(t, dir.ModTime().After(origModTime))
	checkListing(t, dir, []string(nil))
	root, err := vfs.Root()
	require.NoError(t, err)
	checkListing(t, root, []string{"dir,0,true"})

	// check the underlying r.Fremote
	fstest.CheckListingWithPrecision(t, r.Fremote, []fstest.Item{}, []string{"dir"}, r.Fremote.Precision())

	// read only check
	vfs.Opt.ReadOnly = true
	err = dir.RemoveName("potato")
	assert.Equal(t, EROFS, err)
}

func TestDirRename(t *testing.T) {
	r, vfs, dir, file1 := dirCreate(t)

	features := r.Fremote.Features()
	if features.DirMove == nil && features.Move == nil && features.Copy == nil {
		t.Skip("can't rename directories")
	}

	file3 := r.WriteObject(context.Background(), "dir/file3", "file3 contents!", t1)
	fstest.CheckListingWithPrecision(t, r.Fremote, []fstest.Item{file1, file3}, []string{"dir"}, r.Fremote.Precision())

	root, err := vfs.Root()
	require.NoError(t, err)

	err = dir.Rename("not found", "tuba", dir)
	assert.Equal(t, ENOENT, err)

	// Rename a directory
	err = root.Rename("dir", "dir2", root)
	assert.NoError(t, err)
	checkListing(t, root, []string{"dir2,0,true"})
	checkListing(t, dir, []string{"file1,14,false", "file3,15,false"})

	// check the underlying r.Fremote
	file1.Path = "dir2/file1"
	file3.Path = "dir2/file3"
	fstest.CheckListingWithPrecision(t, r.Fremote, []fstest.Item{file1, file3}, []string{"dir2"}, r.Fremote.Precision())

	// refetch dir
	node, err := vfs.Stat("dir2")
	assert.NoError(t, err)
	dir = node.(*Dir)

	// Rename a file
	origModTime := dir.ModTime()
	time.Sleep(100 * time.Millisecond) // for low rez Windows timers
	err = dir.Rename("file1", "file2", root)
	assert.NoError(t, err)
	assert.True(t, dir.ModTime().After(origModTime))
	checkListing(t, root, []string{"dir2,0,true", "file2,14,false"})
	checkListing(t, dir, []string{"file3,15,false"})

	// check the underlying r.Fremote
	file1.Path = "file2"
	fstest.CheckListingWithPrecision(t, r.Fremote, []fstest.Item{file1, file3}, []string{"dir2"}, r.Fremote.Precision())

	// Rename a file on top of another file
	err = root.Rename("file2", "file3", dir)
	assert.NoError(t, err)
	checkListing(t, root, []string{"dir2,0,true"})
	checkListing(t, dir, []string{"file3,14,false"})

	// check the underlying r.Fremote
	file1.Path = "dir2/file3"
	fstest.CheckListingWithPrecision(t, r.Fremote, []fstest.Item{file1}, []string{"dir2"}, r.Fremote.Precision())

	// rename an empty directory
	_, err = root.Mkdir("empty directory")
	assert.NoError(t, err)
	checkListing(t, root, []string{
		"dir2,0,true",
		"empty directory,0,true",
	})
	err = root.Rename("empty directory", "renamed empty directory", root)
	assert.NoError(t, err)
	checkListing(t, root, []string{
		"dir2,0,true",
		"renamed empty directory,0,true",
	})
	// ...we don't check the underlying f.Fremote because on
	// bucket-based remotes the directory won't be there

	// read only check
	vfs.Opt.ReadOnly = true
	err = dir.Rename("potato", "tuba", dir)
	assert.Equal(t, EROFS, err)

	// Rename a dir, check that key was correctly renamed in dir.parent.items
	vfs.Opt.ReadOnly = false
	_, ok := dir.parent.items["dir2"]
	assert.True(t, ok, "dir.parent.items should have 'dir2' key before rename")
	_, ok = dir.parent.items["dir3"]
	assert.False(t, ok, "dir.parent.items should not have 'dir3' key before rename")
	dir.renameTree("dir3") // rename dir2 to dir3
	_, ok = dir.parent.items["dir2"]
	assert.False(t, ok, "dir.parent.items should not have 'dir2' key after rename")
	d, ok := dir.parent.items["dir3"]
	assert.True(t, ok, fmt.Sprintf("expected to find 'dir3' key in dir.parent.items after rename, got %v", dir.parent.items))
	assert.Equal(t, dir, d, `expected renamed dir to match value of dir.parent.items["dir3"]`)
}

func TestDirStructSize(t *testing.T) {
	t.Logf("Dir struct has size %d bytes", unsafe.Sizeof(Dir{}))
}

// Check that open files appear in the directory listing properly after a forget
func TestDirFileOpen(t *testing.T) {
	_, vfs, dir, _ := dirCreate(t)

	assert.False(t, dir.hasVirtual())
	assert.False(t, dir.parent.hasVirtual())

	_, err := dir.Mkdir("sub")
	require.NoError(t, err)

	assert.True(t, dir.hasVirtual())
	assert.True(t, dir.parent.hasVirtual())

	fd0, err := vfs.Create("dir/sub/file0")
	require.NoError(t, err)
	_, err = fd0.Write([]byte("hello"))
	require.NoError(t, err)
	defer func() {
		require.NoError(t, fd0.Close())
	}()

	fd2, err := vfs.Create("dir/sub/file2")
	require.NoError(t, err)
	_, err = fd2.Write([]byte("hello world!"))
	require.NoError(t, err)
	require.NoError(t, fd2.Close())
	assert.True(t, dir.hasVirtual())

	assert.True(t, dir.hasVirtual())
	assert.True(t, dir.parent.hasVirtual())

	// Now forget the directory
	hasVirtual := dir.parent.ForgetAll()
	assert.True(t, hasVirtual)

	assert.True(t, dir.hasVirtual())
	assert.True(t, dir.parent.hasVirtual())

	// Check the files can still be found
	fi, err := vfs.Stat("dir/sub/file0")
	require.NoError(t, err)
	assert.Equal(t, int64(5), fi.Size())

	fi, err = vfs.Stat("dir/sub/file2")
	require.NoError(t, err)
	assert.Equal(t, int64(12), fi.Size())
}

func TestDirEntryModTimeInvalidation(t *testing.T) {
	r, vfs := newTestVFS(t)
	features := r.Fremote.Features()
	if !features.DirModTimeUpdatesOnWrite {
		t.Skip("Need DirModTimeUpdatesOnWrite")
	}
	if features.IsLocal && runtime.GOOS == "windows" {
		t.Skip("dirent modtime is unreliable on Windows filesystems")
	}

	r.WriteObject(context.Background(), "dir/file1", "file1 contents", t1)

	// Read the modtime of the directory fresh
	vfs.FlushDirCache()
	node, err := vfs.Stat("dir")
	require.NoError(t, err)
	modTime1 := node.(*Dir).DirEntry().ModTime(context.Background())

	// Wait some time (we wait for Precision+10%), then write another file
	// which should update the ModTime of the directory.
	prec := (11 * vfs.f.Precision()) / 10
	time.Sleep(max(100*time.Millisecond, prec))
	r.WriteObject(context.Background(), "dir/file2", "file2 contents", t2)

	// Read the modtime of the directory fresh again - it should have changed
	vfs.FlushDirCache()
	node2, err := vfs.Stat("dir")
	require.NoError(t, err)
	modTime2 := node2.(*Dir).DirEntry().ModTime(context.Background())

	// ModTime of directory must be different after second file was written.
	if modTime1.Equal(modTime2) {
		t.Error("ModTime not invalidated")
	}
}

func TestDirMetadataExtension(t *testing.T) {
	r, vfs, dir, _ := dirCreate(t)
	root, err := vfs.Root()
	require.NoError(t, err)
	features := r.Fremote.Features()

	checkListing(t, dir, []string{"file1,14,false"})
	checkListing(t, root, []string{"dir,0,true"})

	node, err := vfs.Stat("dir/file1")
	require.NoError(t, err)
	require.True(t, node.IsFile())

	node, err = vfs.Stat("dir")
	require.NoError(t, err)
	require.True(t, node.IsDir())

	// Check metadata files do not exist
	_, err = vfs.Stat("dir/file1.metadata")
	require.Error(t, err, ENOENT)
	_, err = vfs.Stat("dir.metadata")
	require.Error(t, err, ENOENT)

	// Configure metadata extension
	vfs.Opt.MetadataExtension = ".metadata"

	// Check metadata for file does exist
	node, err = vfs.Stat("dir/file1.metadata")
	require.NoError(t, err)
	require.True(t, node.IsFile())
	size := node.Size()
	assert.Greater(t, size, int64(1))
	modTime := node.ModTime()

	// ...and is now in the listing
	checkListing(t, dir, []string{"file1,14,false", fmt.Sprintf("file1.metadata,%d,false", size)})

	// ...and is a JSON blob with correct "mtime" key
	blob, err := vfs.ReadFile("dir/file1.metadata")
	require.NoError(t, err)
	var metadata map[string]string
	err = json.Unmarshal(blob, &metadata)
	require.NoError(t, err)
	if features.ReadMetadata {
		assert.Equal(t, modTime.Format(time.RFC3339Nano), metadata["mtime"])
	}

	// Check metadata for dir does exist
	node, err = vfs.Stat("dir.metadata")
	require.NoError(t, err)
	require.True(t, node.IsFile())
	size = node.Size()
	assert.Greater(t, size, int64(1))
	modTime = node.ModTime()

	// ...and is now in the listing
	checkListing(t, root, []string{"dir,0,true", fmt.Sprintf("dir.metadata,%d,false", size)})

	// ...and is a JSON blob with correct "mtime" key
	blob, err = vfs.ReadFile("dir.metadata")
	require.NoError(t, err)
	clear(metadata)
	err = json.Unmarshal(blob, &metadata)
	require.NoError(t, err)
	if features.ReadDirMetadata {
		assert.Equal(t, modTime.Format(time.RFC3339Nano), metadata["mtime"])
	}

	// Check metadata for a file being written, which has no object
	// yet, exists and is empty
	fd, err := vfs.OpenFile("dir/newfile", os.O_WRONLY|os.O_CREATE, 0666)
	require.NoError(t, err)
	node, err = vfs.Stat("dir/newfile.metadata")
	require.NoError(t, err)
	require.True(t, node.IsFile())
	blob, err = vfs.ReadFile("dir/newfile.metadata")
	require.NoError(t, err)
	assert.Equal(t, "{}", string(blob))
	err = fd.Close()
	if !errors.Is(err, fs.ErrorCantUploadEmptyFiles) {
		require.NoError(t, err)
	}
}

// Check that renaming a directory leaves its parent's directory entries alone,
// so it can't corrupt the parent's map while the parent is iterating it.
func TestDirRenameParentEntries(t *testing.T) {
	_, vfs := newTestVFS(t)

	root, err := vfs.Root()
	require.NoError(t, err)
	dir, err := root.Mkdir("dir")
	require.NoError(t, err)

	// Hold the root's read lock, as ForgetAll and ReadDirAll do while they
	// iterate the root's entries, and rename the directory underneath it.
	root.mu.RLock()
	defer root.mu.RUnlock()
	before := slices.Sorted(maps.Keys(root.items))

	done := make(chan struct{})
	go func() {
		defer close(done)
		dir.rename(root, fs.NewDir("dir2", t1))
	}()
	<-done

	assert.Equal(t, before, slices.Sorted(maps.Keys(root.items)))
}

// directPathFs wraps an Fs, optionally advertising fs.Features.DirectPathLookup and
// denying listings, to exercise path lookup without ancestor listings.
type directPathFs struct {
	fs.Fs
	features *fs.Features

	mu       sync.Mutex
	denied   map[string]bool
	listCall map[string]int
	lists    map[string]fs.DirEntries
	objects  map[string]fs.Object
}

// newDirectPathFs wraps f, advertising DirectPathLookup if requested
func newDirectPathFs(f fs.Fs, directPath bool) *directPathFs {
	features := *f.Features()
	features.DirectPathLookup = directPath
	return &directPathFs{
		Fs:       f,
		features: &features,
		denied:   make(map[string]bool),
		listCall: make(map[string]int),
		lists:    make(map[string]fs.DirEntries),
		objects:  make(map[string]fs.Object),
	}
}

// Features returns the wrapped features
func (f *directPathFs) Features() *fs.Features {
	return f.features
}

// deny makes List fail for the given directories
func (f *directPathFs) deny(dirs ...string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, dir := range dirs {
		f.denied[dir] = true
	}
}

// allow makes List work again for every directory
func (f *directPathFs) allow() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.denied = make(map[string]bool)
}

// setList overrides the listing for dir; nil represents an empty listing.
func (f *directPathFs) setList(dir string, entries fs.DirEntries) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lists[dir] = entries
}

// setObject overrides the object lookup; nil represents ErrorIsDir.
func (f *directPathFs) setObject(remote string, o fs.Object) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.objects[remote] = o
}

// calls returns the number of List calls made for dir
func (f *directPathFs) calls(dir string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.listCall[dir]
}

// TestVFSStatDirectPathLinksDirCollision checks link precedence for both directory proofs.
func TestVFSStatDirectPathLinksDirCollision(t *testing.T) {
	ctx := context.Background()
	for _, test := range []struct {
		name     string
		child    bool
		wantFile bool
	}{
		{name: "object lookup"},
		{name: "listing proof", child: true, wantFile: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			f := newDirectPathMemory(t)
			writeDirectPathObject(t, f, "a/b/c/d/e"+fs.LinkSuffix, "target")
			if test.child {
				writeDirectPathObject(t, f, "a/b/c/d/e/child", "x")
			}
			f.deny("", "a", "a/b", "a/b/c", "a/b/c/d")
			f.setObject("a/b/c/d/e", nil)

			opt := vfscommon.Opt
			opt.Links = true
			vfs := newDirectPathVFS(t, ctx, f, &opt)

			node, err := vfs.Stat("a/b/c/d/e")
			require.NoError(t, err)
			if test.wantFile {
				file, ok := node.(*File)
				require.True(t, ok, "expected the link to win over ErrorIsDir")
				assert.True(t, file.IsSymlink())
			} else {
				assert.True(t, node.IsDir(), "expected ErrorIsDir to win over the link")
			}
		})
	}
}

// TestVFSStatDirectPathSyntheticNotVirtual checks made up ancestors are not
// virtual entries, so forgetting the cache drops them.
func TestVFSStatDirectPathSyntheticNotVirtual(t *testing.T) {
	ctx := context.Background()
	f := newDirectPathMemory(t)
	f.deny("", "a", "a/b")
	vfs := newDirectPathVFS(t, ctx, f, nil)

	_, err := vfs.Stat("a/b/c/d/absent")
	require.ErrorIs(t, err, ENOENT)
	assert.False(t, vfs.root.hasVirtual())
	require.NotNil(t, vfs.root.cachedDir("a/b/c/d"))

	// A repeat lookup uses the cached hints and still walks for
	// normalization, rather than treating them as proven.
	calls := f.calls("")
	_, err = vfs.Stat("a/b/c/d/absent")
	require.ErrorIs(t, err, ENOENT)
	assert.Equal(t, calls+1, f.calls(""), "repeat lookup skipped the normalization walk")

	assert.False(t, vfs.root.ForgetAll())
	assert.Nil(t, vfs.root.cachedDir("a"))
}

// TestVFSStatDirectPathSyntheticPending checks a pending upload keeps its
// made up ancestors and itself alive when the cache is forgotten.
func TestVFSStatDirectPathSyntheticPending(t *testing.T) {
	ctx := context.Background()
	f := newDirectPathMemory(t)
	writeDirectPathObject(t, f, "a/b/c/d/e/child", "x")
	f.deny("", "a", "a/b", "a/b/c", "a/b/c/d")
	vfs := newDirectPathVFS(t, ctx, f, nil)

	fd, err := vfs.Create("a/b/c/d/e/pending")
	require.NoError(t, err)
	_, err = fd.Write([]byte("pending"))
	require.NoError(t, err)
	assert.True(t, vfs.root.hasVirtual())

	require.True(t, vfs.root.ForgetAll())
	node, err := vfs.Stat("a/b/c/d/e/pending")
	require.NoError(t, err)
	assert.True(t, node.IsFile())
	require.NoError(t, fd.Close())
}

// newDirectPathRun returns a wrapped test Fs for the DirectPathLookup tests
//
// It skips backends which can't look up a path without listing ancestors.
func newDirectPathRun(t *testing.T, directPath bool) *directPathFs {
	t.Helper()
	r := fstest.NewRun(t)
	features := r.Fremote.Features()
	if !features.IsLocal && !features.DirectPathLookup {
		t.Skipf("skipping: %v can't look up paths without listing ancestors", r.Fremote)
	}
	return newDirectPathFs(r.Fremote, directPath)
}

// List denies the configured directories and delegates the rest
func (f *directPathFs) List(ctx context.Context, dir string) (fs.DirEntries, error) {
	f.mu.Lock()
	f.listCall[dir]++
	deny := f.denied[dir]
	entries, overridden := f.lists[dir]
	f.mu.Unlock()
	if deny {
		return nil, fs.ErrorPermissionDenied
	}
	if overridden {
		return entries, nil
	}
	return f.Fs.List(ctx, dir)
}

// NewObject uses an override if there is one and delegates the rest
func (f *directPathFs) NewObject(ctx context.Context, remote string) (fs.Object, error) {
	f.mu.Lock()
	o, overridden := f.objects[remote]
	f.mu.Unlock()
	if overridden {
		if o == nil {
			return nil, fs.ErrorIsDir
		}
		return o, nil
	}
	return f.Fs.NewObject(ctx, remote)
}

// newDirectPathVFS registers cleanup for a direct-path test VFS.
func newDirectPathVFS(t *testing.T, ctx context.Context, f fs.Fs, opt *vfscommon.Options) *VFS {
	t.Helper()
	vfs := New(ctx, f, opt)
	t.Cleanup(func() { cleanupVFS(t, vfs) })
	return vfs
}

// writeDirectPathObject seeds a remote independently of the VFS.
func writeDirectPathObject(t *testing.T, f fs.Fs, remote, contents string) {
	t.Helper()
	_, err := operations.Rcat(context.Background(), f, remote, io.NopCloser(strings.NewReader(contents)), t1, nil)
	require.NoError(t, err)
}

// writeDirectPathObjects creates a directory with two files and a subdirectory.
func writeDirectPathObjects(t *testing.T, f fs.Fs) {
	t.Helper()
	writeDirectPathObject(t, f, "a/b/c/d/deep", "deep contents")
	writeDirectPathObject(t, f, "a/b/c/d/f", "sibling")
	writeDirectPathObject(t, f, "a/b/c/d/e/child", "child contents")
}

// TestVFSStatDirectPathAncestors checks that only the immediate parent is
// listed and that its cache is reused for siblings.
func TestVFSStatDirectPathAncestors(t *testing.T) {
	ctx := context.Background()
	f := newDirectPathRun(t, true)
	writeDirectPathObjects(t, f)
	f.deny("", "a", "a/b", "a/b/c")

	vfs := newDirectPathVFS(t, ctx, f, nil)

	node, err := vfs.Stat("a/b/c/d/deep")
	require.NoError(t, err)
	require.True(t, node.IsFile())
	assert.Equal(t, "deep", node.Name())

	// Only a/b/c/d was listed, never its ancestors
	for _, ancestor := range []string{"", "a", "a/b", "a/b/c"} {
		assert.Zero(t, f.calls(ancestor), "listed %q", ancestor)
	}
	assert.Equal(t, 1, f.calls("a/b/c/d"))

	// The parent cache is reused for a sibling
	node, err = vfs.Stat("a/b/c/d/f")
	require.NoError(t, err)
	require.True(t, node.IsFile())
	assert.Equal(t, 1, f.calls("a/b/c/d"))

	// The file can be read
	fd, err := vfs.Open("a/b/c/d/deep")
	require.NoError(t, err)
	data, err := io.ReadAll(fd)
	require.NoError(t, err)
	require.NoError(t, fd.Close())
	assert.Equal(t, "deep contents", string(data))

	// The unreadable root doesn't expose the made up ancestors
	root, err := vfs.Root()
	require.NoError(t, err)
	_, err = root.ReadDirAll()
	require.ErrorIs(t, err, fs.ErrorPermissionDenied)

	// Once it can be read the synthetic nodes are replaced by real entries
	f.allow()
	entries, err := root.ReadDirAll()
	require.NoError(t, err)
	require.Len(t, entries, 1)
	assert.Equal(t, "a", entries[0].Name())
	assert.True(t, entries[0].IsDir())

	node, err = vfs.Stat("a/b/c/d/deep")
	require.NoError(t, err)
	require.True(t, node.IsFile())
}

// TestVFSStatDirectPathDeniedParent checks lookup of the target itself when
// its parent and ancestors can't be listed.
func TestVFSStatDirectPathDeniedParent(t *testing.T) {
	ctx := context.Background()
	f := newDirectPathRun(t, true)
	writeDirectPathObjects(t, f)
	f.deny("", "a", "a/b", "a/b/c", "a/b/c/d", "a/b/c/d/f")

	vfs := newDirectPathVFS(t, ctx, f, nil)

	// A directory is proved by listing the target itself
	node, err := vfs.Stat("a/b/c/d/e")
	require.NoError(t, err)
	require.True(t, node.IsDir())
	assert.Equal(t, 1, f.calls("a/b/c/d/e"))

	// Its listing was cached, so reading it doesn't list it again
	entries, err := node.(*Dir).ReadDirAll()
	require.NoError(t, err)
	require.Len(t, entries, 1)
	assert.Equal(t, "child", entries[0].Name())
	assert.Equal(t, 1, f.calls("a/b/c/d/e"))

	// A file is proved by an object lookup even when listing it is denied
	node, err = vfs.Stat("a/b/c/d/f")
	require.NoError(t, err)
	require.True(t, node.IsFile())
	fd, err := vfs.Open("a/b/c/d/f")
	require.NoError(t, err)
	data, err := io.ReadAll(fd)
	require.NoError(t, err)
	require.NoError(t, fd.Close())
	assert.Equal(t, "sibling", string(data))

	// An empty listing doesn't prove the target exists; the denied parent
	// can't be distinguished from a missing entry.
	f.setList("a/b/c/d/Missing", nil)
	_, err = vfs.Stat("a/b/c/d/Missing")
	require.ErrorIs(t, err, fs.ErrorPermissionDenied)
}

// TestVFSStatDirectPathFilters checks that entries looked up directly are
// still subject to the filters.
func TestVFSStatDirectPathFilters(t *testing.T) {
	ctx, fi := filter.AddConfig(context.Background())
	require.NoError(t, fi.Add(false, "/a/b/c/d/f"))

	f := newDirectPathRun(t, true)
	writeDirectPathObjects(t, f)
	f.deny("", "a", "a/b", "a/b/c", "a/b/c/d")

	vfs := newDirectPathVFS(t, ctx, f, nil)

	_, err := vfs.Stat("a/b/c/d/f")
	require.ErrorIs(t, err, ENOENT)

	node, err := vfs.Stat("a/b/c/d/e")
	require.NoError(t, err)
	require.True(t, node.IsDir())
}

// TestVFSStatDirectPathUnprovenAncestors checks that made up ancestors of a
// missing target are not shown in a later listing.
func TestVFSStatDirectPathUnprovenAncestors(t *testing.T) {
	ctx := context.Background()
	f := newDirectPathRun(t, true)
	// Object stores can't have empty directories, which makes the VFS keep
	// added directories which a listing doesn't show.
	f.features.CanHaveEmptyDirectories = false
	writeDirectPathObject(t, f, "real/thing", "contents")

	vfs := newDirectPathVFS(t, ctx, f, nil)

	_, err := vfs.Stat("missing/a/b/c")
	require.ErrorIs(t, err, ENOENT)

	root, err := vfs.Root()
	require.NoError(t, err)
	entries, err := root.ReadDirAll()
	require.NoError(t, err)
	require.Len(t, entries, 1)
	assert.Equal(t, "real", entries[0].Name())

	_, err = vfs.Stat("missing")
	require.ErrorIs(t, err, ENOENT)

	// A current listing is authoritative about absence
	_, err = vfs.Stat("missing/a/b")
	require.ErrorIs(t, err, ENOENT)
	assert.Equal(t, 1, f.calls(""))
	assert.Nil(t, root.cachedDir("missing"))
}

// TestVFSStatDirectPathCollision checks that an object wins over a
// directory with the same name, as it does in a listing.
func TestVFSStatDirectPathCollision(t *testing.T) {
	newFs := func(t *testing.T) *directPathFs {
		t.Helper()
		f := newDirectPathRun(t, true)
		o := object.NewMemoryObject("x", t1, []byte("object"))
		child := object.NewMemoryObject("x/child", t1, []byte("child"))
		f.setList("", fs.DirEntries{fs.NewDir("x", t1), o})
		f.setList("x", fs.DirEntries{child})
		f.setObject("x", o)
		f.setObject("x/child", child)
		return f
	}

	for _, denied := range []bool{false, true} {
		t.Run(fmt.Sprintf("parent_denied=%t", denied), func(t *testing.T) {
			f := newFs(t)
			if denied {
				f.deny("")
			}
			vfs := newDirectPathVFS(t, context.Background(), f, nil)
			node, err := vfs.Stat("x")
			require.NoError(t, err)
			require.True(t, node.IsFile())

			_, err = vfs.Stat("x/child")
			require.ErrorIs(t, err, ENOENT)
		})
	}
}

// TestVFSStatDirectPathStaleAncestor checks that an expired ancestor cache
// isn't refreshed by listing the ancestor.
func TestVFSStatDirectPathStaleAncestor(t *testing.T) {
	ctx := context.Background()
	f := newDirectPathRun(t, true)
	writeDirectPathObjects(t, f)

	vfs := newDirectPathVFS(t, ctx, f, nil)

	// Read "a" so it has a cached listing
	node, err := vfs.Stat("a/b")
	require.NoError(t, err)
	require.True(t, node.IsDir())
	require.Equal(t, 1, f.calls("a"))

	// Add a path under "a" which the cached listing doesn't have
	writeDirectPathObject(t, f, "a/new/x/y", "new")
	callsBefore := f.calls("a")

	// Expire "a"'s listing
	root, err := vfs.Root()
	require.NoError(t, err)
	a := root.cachedDir("a")
	require.NotNil(t, a)
	a.mu.Lock()
	a.read = time.Now().Add(-2 * time.Duration(vfs.Opt.DirCacheTime))
	a.mu.Unlock()

	node, err = vfs.Stat("a/new/x/y")
	require.NoError(t, err)
	require.True(t, node.IsFile())

	// Only the immediate parent was listed
	assert.Equal(t, callsBefore, f.calls("a"))
	assert.Equal(t, 0, f.calls("a/new"))
	assert.Equal(t, 1, f.calls("a/new/x"))
}

// TestVFSStatDirectPathVirtual checks cached virtual entries are used when
// the parent can't be listed.
func TestVFSStatDirectPathVirtual(t *testing.T) {
	ctx := context.Background()
	f := newDirectPathRun(t, true)
	writeDirectPathObjects(t, f)
	f.deny("", "a", "a/b", "a/b/c", "a/b/c/d")

	vfs := newDirectPathVFS(t, ctx, f, nil)

	node, err := vfs.Stat("a/b/c/d")
	require.NoError(t, err)
	dir := node.(*Dir)

	dir.AddVirtual("pending", 123, false)
	// Force the next lookup to try listing the denied parent
	dir.mu.Lock()
	dir.read = time.Time{}
	dir.mu.Unlock()
	calls := f.calls("a/b/c/d")

	node, err = vfs.Stat("a/b/c/d/pending")
	require.NoError(t, err)
	require.True(t, node.IsFile())
	assert.Equal(t, int64(123), node.Size())
	assert.Equal(t, calls+1, f.calls("a/b/c/d"))
	assert.Equal(t, 0, f.calls("a/b/c/d/pending"))
}

// TestVFSStatDirectPathAncestorFilter checks an excluded ancestor is not
// found and is never listed.
func TestVFSStatDirectPathAncestorFilter(t *testing.T) {
	f := newDirectPathRun(t, true)
	writeDirectPathObjects(t, f)

	ctx, fi := filter.AddConfig(context.Background())
	require.NoError(t, fi.Add(false, "/a/"))
	vfs := newDirectPathVFS(t, ctx, f, nil)

	_, err := vfs.Stat("a/b/c/d/deep")
	require.ErrorIs(t, err, ENOENT)
	assert.Equal(t, 0, f.calls("a"))
}

// newDirectPathMemory returns a wrapped in-memory Fs for the direct path
// tests, with a name unique to the test.
func newDirectPathMemory(t *testing.T) *directPathFs {
	t.Helper()
	name := strings.NewReplacer("/", "-", "_", "-").Replace(t.Name())
	f, err := fs.NewFs(context.Background(), ":memory:"+name)
	require.NoError(t, err)
	return newDirectPathFs(f, true)
}

// TestVFSStatDirectPathNormalization checks that a cached ancestor is still
// found with the same case and unicode normalization rules as a listing.
func TestVFSStatDirectPathNormalization(t *testing.T) {
	ctx := context.Background()
	tests := []struct {
		name    string
		created string
		looked  string
		caseIns bool
	}{
		{"unicode", "caf\u00e9/file", "cafe\u0301/file", false},
		{"unicode-reverse", "cafe\u0301/file", "caf\u00e9/file", false},
		{"case", "Dir/file", "dir/file", true},
		{"case-upper", "dir/file", "DIR/file", true},
	}
	for _, test := range tests {
		for _, warm := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/warm=%v", test.name, warm), func(t *testing.T) {
				f := newDirectPathMemory(t)
				writeDirectPathObject(t, f, test.created, "x")

				opt := vfscommon.Opt
				opt.CaseInsensitive = test.caseIns
				vfs := newDirectPathVFS(t, ctx, f, &opt)

				if warm {
					_, err := vfs.ReadDir("")
					require.NoError(t, err)
				}
				node, err := vfs.Stat(test.looked)
				require.NoError(t, err)
				require.True(t, node.IsFile())
			})
		}
	}
}

// TestVFSStatDirectPathGhostAncestor checks that a failed lookup doesn't
// leave a made up ancestor which later looks like a real directory.
func TestVFSStatDirectPathGhostAncestor(t *testing.T) {
	ctx := context.Background()
	f := newDirectPathMemory(t)
	f.deny("")
	vfs := newDirectPathVFS(t, ctx, f, nil)

	_, err := vfs.Stat("ghost/x")
	require.Error(t, err)

	_, err = vfs.Stat("ghost")
	require.Error(t, err, "made up ancestor reported as existing")

	// Once the remote can be read and the directory really exists it is
	// found normally.
	f.allow()
	writeDirectPathObject(t, f, "ghost/file", "x")
	node, err := vfs.Stat("ghost")
	require.NoError(t, err)
	require.True(t, node.IsDir())
}

// TestVFSStatDirectPathNodeIdentity checks that a probe reuses a cached file
// node instead of replacing it and changing its inode.
func TestVFSStatDirectPathNodeIdentity(t *testing.T) {
	ctx := context.Background()
	f := newDirectPathMemory(t)
	writeDirectPathObject(t, f, "a/b/c/d/f", "x")
	vfs := newDirectPathVFS(t, ctx, f, nil)

	first, err := vfs.Stat("a/b/c/d/f")
	require.NoError(t, err)

	d := vfs.root.cachedDir("a/b/c/d")
	require.NotNil(t, d)
	d.mu.Lock()
	d.read = time.Time{}
	d.mu.Unlock()
	f.deny("a/b/c/d")

	second, err := vfs.Stat("a/b/c/d/f")
	require.NoError(t, err)
	assert.Same(t, first.(*File), second.(*File), "probe replaced the cached file node")
	assert.Equal(t, first.Inode(), second.Inode())
}

// TestVFSStatDirectPathProbeFilteredDir checks that a directory whose
// children are all excluded is still found, but the children stay hidden.
func TestVFSStatDirectPathProbeFilteredDir(t *testing.T) {
	ctx, fi := filter.AddConfig(context.Background())
	require.NoError(t, fi.Add(false, "/a/b/c/d/e/child"))
	f := newDirectPathMemory(t)
	writeDirectPathObject(t, f, "a/b/c/d/e/child", "x")
	f.deny("", "a", "a/b", "a/b/c", "a/b/c/d")
	vfs := newDirectPathVFS(t, ctx, f, nil)

	node, err := vfs.Stat("a/b/c/d/e")
	require.NoError(t, err)
	require.True(t, node.IsDir())
	assert.Equal(t, 1, f.calls("a/b/c/d/e"), "probing should list the target once")

	entries, err := node.(*Dir).ReadDirAll()
	require.NoError(t, err)
	assert.Empty(t, entries)
}

// TestVFSStatDirectPathAbsentPrefix checks that a successful empty listing
// doesn't prove a directory exists, even if empty directories are allowed.
func TestVFSStatDirectPathAbsentPrefix(t *testing.T) {
	ctx := context.Background()
	f := newDirectPathMemory(t)
	// Object stores can have empty directories, but an empty listing of a
	// nonexistent prefix is indistinguishable from one.
	f.features.CanHaveEmptyDirectories = true
	f.setList("a/b/c/d/marker", nil)
	vfs := newDirectPathVFS(t, ctx, f, nil)
	f.deny("", "a", "a/b", "a/b/c", "a/b/c/d")

	_, err := vfs.Stat("a/b/c/d/marker")
	require.Error(t, err, "an empty listing must not prove a directory exists")
}

// TestVFSStatDirectPathLinks checks that a link behind a denied parent is
// found through its link suffix.
func TestVFSStatDirectPathLinks(t *testing.T) {
	ctx := context.Background()
	f := newDirectPathMemory(t)
	writeDirectPathObject(t, f, "a/b/c/d/link"+fs.LinkSuffix, "target")
	f.deny("", "a", "a/b", "a/b/c", "a/b/c/d")

	opt := vfscommon.Opt
	opt.Links = true
	vfs := newDirectPathVFS(t, ctx, f, &opt)

	node, err := vfs.Stat("a/b/c/d/link")
	require.NoError(t, err)
	file, ok := node.(*File)
	require.True(t, ok)
	assert.True(t, file.IsSymlink())
}

// TestVFSStatDirectPathSyntheticAdd checks that a made up directory can't
// overwrite an entry which appeared in the meantime, such as a pending
// upload.
func TestVFSStatDirectPathSyntheticAdd(t *testing.T) {
	f := newDirectPathMemory(t)
	vfs := newDirectPathVFS(t, context.Background(), f, nil)

	dir := vfs.root
	dir.AddVirtual("pending", 123, false)
	dir.mu.RLock()
	pending := dir.items["pending"]
	dir.mu.RUnlock()
	require.NotNil(t, pending)

	child := newDir(vfs, f, dir, fs.NewDir("pending", time.Time{}))
	child.synthetic = true
	node := dir.addSyntheticDir(child)
	assert.Same(t, pending, node)

	dir.mu.RLock()
	assert.Same(t, pending, dir.items["pending"])
	dir.mu.RUnlock()
}

// TestVFSStatDirectPathProbedDirNotVirtual checks that an observed directory
// isn't kept as an empty directory marker after it disappears from a real
// listing, while genuine virtual directories still are.
func TestVFSStatDirectPathProbedDirNotVirtual(t *testing.T) {
	ctx := context.Background()
	f := newDirectPathMemory(t)
	require.False(t, f.Features().CanHaveEmptyDirectories)
	writeDirectPathObject(t, f, "a/b/c/d/e/child", "x")
	f.deny("", "a", "a/b", "a/b/c", "a/b/c/d")
	vfs := newDirectPathVFS(t, ctx, f, nil)

	node, err := vfs.Stat("a/b/c/d/e")
	require.NoError(t, err)
	dir := node.(*Dir)
	parent := dir.parent

	// A directory created locally is still a virtual empty directory.
	parent.AddVirtual("empty-marker", 0, true)

	// The probed directory disappears from the remote.
	child, err := f.NewObject(ctx, "a/b/c/d/e/child")
	require.NoError(t, err)
	require.NoError(t, operations.DeleteFile(ctx, child))
	f.allow()

	entries, err := parent.ReadDirAll()
	require.NoError(t, err)
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	assert.NotContains(t, names, "e")
	assert.Contains(t, names, "empty-marker")
}

// TestVFSStatDirectPathDirNodeIdentity checks that a reprobed directory keeps
// its node, inode and cached or virtual children.
func TestVFSStatDirectPathDirNodeIdentity(t *testing.T) {
	ctx := context.Background()
	f := newDirectPathMemory(t)
	writeDirectPathObject(t, f, "a/b/c/d/e/child", "x")
	f.deny("", "a", "a/b", "a/b/c", "a/b/c/d")
	vfs := newDirectPathVFS(t, ctx, f, nil)

	first, err := vfs.Stat("a/b/c/d/e")
	require.NoError(t, err)
	dir := first.(*Dir)
	dir.mu.RLock()
	child := dir.items["child"]
	dir.mu.RUnlock()
	require.NotNil(t, child)

	dir.AddVirtual("pending", 42, false)
	dir.mu.Lock()
	dir.read = time.Time{}
	dir.mu.Unlock()

	second, err := vfs.Stat("a/b/c/d/e")
	require.NoError(t, err)
	assert.Same(t, dir, second)
	assert.Equal(t, first.Inode(), second.Inode())

	dir.mu.RLock()
	assert.Same(t, child, dir.items["child"])
	pending := dir.items["pending"]
	dir.mu.RUnlock()
	assert.NotNil(t, pending, "virtual child was lost")
}

// TestVFSStatDirectPathNormalizationDuplicate checks that a duplicate
// normalized match found by the fallback walk is reported, not hidden as a
// missing file.
func TestVFSStatDirectPathNormalizationDuplicate(t *testing.T) {
	ctx := context.Background()
	for _, warm := range []bool{true, false} {
		t.Run(fmt.Sprintf("warm=%v", warm), func(t *testing.T) {
			f := newDirectPathMemory(t)
			for _, remote := range []string{"Dir/file", "dir/file"} {
				writeDirectPathObject(t, f, remote, "x")
			}
			opt := vfscommon.Opt
			opt.CaseInsensitive = true
			vfs := newDirectPathVFS(t, ctx, f, &opt)
			if warm {
				_, err := vfs.ReadDir("")
				require.NoError(t, err)
			}
			_, err := vfs.Stat("DIR/file")
			require.Error(t, err)
			assert.Contains(t, err.Error(), "duplicate filename")
		})
	}
}

// TestVFSStatNoDirectPath checks the original walk when the feature is off.
func TestVFSStatNoDirectPath(t *testing.T) {
	ctx := context.Background()
	for _, test := range []string{"unsupported", "disabled"} {
		t.Run(test, func(t *testing.T) {
			f := newDirectPathRun(t, test == "disabled")
			if test == "disabled" {
				f.features.Disable("DirectPathLookup")
			}
			writeDirectPathObjects(t, f)
			vfs := newDirectPathVFS(t, ctx, f, nil)

			node, err := vfs.Stat("a/b/c/d/deep")
			require.NoError(t, err)
			require.True(t, node.IsFile())
			for _, dir := range []string{"", "a", "a/b", "a/b/c", "a/b/c/d"} {
				assert.Equal(t, 1, f.calls(dir), "listing %q", dir)
			}
		})
	}
}
