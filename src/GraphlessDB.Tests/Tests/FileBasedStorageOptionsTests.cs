/**
 * Copyright (c) Small Trading Company Ltd (Destash.com).
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 *
 */

using GraphlessDB.Storage.Services.FileBased;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace GraphlessDB.Tests
{
    [TestClass]
    public sealed class FileBasedStorageOptionsTests
    {
        private static string GetStoragePath(string path)
        {
            using var services = new ServiceCollection()
                .AddFileBasedRDFTripleStoreOptions(o => o.StoragePath = path)
                .BuildServiceProvider();
            return services.GetRequiredService<IOptions<FileBasedRDFTripleStoreOptions>>().Value.StoragePath;
        }

        [TestMethod]
        [DataRow("")]
        [DataRow(" ")]
        public void ABlankPathIsRefused(string path)
        {
            Assert.ThrowsException<OptionsValidationException>(() => GetStoragePath(path));
        }

        [TestMethod]
        public void AnyOtherPathIsUsed()
        {
            Assert.AreEqual("folder", GetStoragePath("folder"));
        }
    }
}
